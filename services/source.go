package services

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"strconv"
	"strings"
	"sync/atomic"
	"syscall"
	"time"

	log "github.com/sirupsen/logrus"
	"github.com/urfave/cli"
	"github.com/webtor-io/torrent-store/links"
	"golang.org/x/net/publicsuffix"
)

// A link's address is the user's to choose, so reads of it go through their
// own HTTP client: it connects only to public addresses on 80 and 443, follows
// redirects by hand with every hop checked against LINK_DENY_HOSTS and our own
// hosts, and takes a 206 only for exactly the bytes asked, of the version the
// descriptor names.

const (
	sourceUA = "Webtor/1 (+https://webtor.io)"
	// hopHeader marks a request of ours to a source: a source that leads back
	// to link-seeder through our own export host is refused there.
	hopHeader    = "X-Link-Seeder-Hop"
	maxRedirects = 5
)

// Classes of a refused read: the X-Link-Error of the answer.
const (
	classGone        = "gone"
	classDenied      = "denied"
	classChanged     = "changed"
	classNoRange     = "no_range"
	classRefused     = "refused"
	classOff         = "off"
	classUnreachable = "unreachable"
	classBusy        = "busy"
	classBlocked     = "blocked"
	classVerdict     = "verdict"
)

// statusOf is the status of a read refused with class: 424 (with Retry-After)
// for what may pass, 404 for what will not.
func statusOf(class string) int {
	switch class {
	case classOff, classUnreachable, classBusy, classVerdict:
		return http.StatusFailedDependency
	}
	return http.StatusNotFound
}

const (
	DenyHostsFileFlag = "link-deny-hosts-file"
	OwnHostsFlag      = "link-own-hosts"
	AllowPrivateFlag  = "link-sources-allow-private"
)

func RegisterSourceFlags(f []cli.Flag) []cli.Flag {
	return append(f,
		cli.StringFlag{
			Name:   DenyHostsFileFlag,
			EnvVar: "LINK_DENY_HOSTS_FILE",
			Usage:  "file of hosts whose links are refused (key LINK_DENY_HOSTS of ConfigMap links), re-read every 30s; * refuses every link",
		},
		cli.StringSliceFlag{
			Name:   OwnHostsFlag,
			EnvVar: "LINK_OWN_HOSTS",
			Usage:  "our own hosts, comma-separated: a source or a redirect onto their sites is refused",
		},
		cli.BoolFlag{
			Name:   AllowPrivateFlag,
			EnvVar: "LINK_SOURCES_ALLOW_PRIVATE",
			Usage:  "lets sources on private networks (RFC 1918, fc00::/7) be read, on ports 80 and 443 only, for a file server next to the instance; loopback, link-local and the other local classes stay refused",
		},
	)
}

var errSourceAddress = errors.New("source address refused: not a public address on port 80 or 443")

const refusedPrivateMsg = "refused a link source on a private network (allow with --" + AllowPrivateFlag +
	" or LINK_SOURCES_ALLOW_PRIVATE=true; loopback, link-local and the other local classes stay refused; logged at most once a minute)"

// sourceControl is the net.Dialer Control of the source client: it judges
// every address a host resolves to, right before connect, so a name that
// resolves to a local address and a redirect to one are judged by the address
// connected to. Only ports 80 and 443. With allowPrivate the private class
// passes, and only the address itself: a NAT64 or 6to4 form of a private
// address is judged as it, yet is not on the private network. A private
// address refused without the flag is logged at most once a minute, without
// the address; the other classes are never logged.
func sourceControl(allowPrivate bool) func(network, address string, c syscall.RawConn) error {
	var warned atomic.Int64 // UnixNano of the last line
	return func(_, address string, _ syscall.RawConn) error {
		ap, err := netip.ParseAddrPort(address)
		if err != nil || ap.Port() != 80 && ap.Port() != 443 {
			return errSourceAddress
		}
		a := ap.Addr()
		class := nonPublicAddrClass(a)
		if class == "" {
			return nil
		}
		if class == "private" && allowPrivate && a.Unmap().IsPrivate() {
			return nil
		}
		if class == "private" && !allowPrivate {
			now, last := time.Now().UnixNano(), warned.Load()
			if now-last >= int64(time.Minute) && warned.CompareAndSwap(last, now) {
				log.Warn(refusedPrivateMsg)
			}
		}
		return errSourceAddress
	}
}

// source is where a link's bytes are read: the address and the version of
// the descriptor. ETag is strong or ""; with "" MTime is the validator.
type source struct {
	URL   string
	Size  int64
	ETag  string
	MTime string
	Loc   *locator // a clip's: its headers, and its cookie for Loc.host; nil for a file
	// Whole: a post's picture, with no size or validator: the object whole,
	// of any version, at most end+1 bytes, over https on every hop.
	Whole bool
}

type sourceClient struct {
	http  *http.Client
	deny  *links.DenyFile
	own   map[string]bool // links.Site of our own hosts
	slots *slots
}

// newSourceClient reads sources through dial; nil dials with sourceControl.
func newSourceClient(deny *links.DenyFile, own []string, allowPrivate bool, dial func(ctx context.Context, network, addr string) (net.Conn, error)) *sourceClient {
	if dial == nil {
		dial = (&net.Dialer{Timeout: 10 * time.Second, Control: sourceControl(allowPrivate)}).DialContext
	}
	sites := map[string]bool{}
	for _, h := range own {
		if h = strings.TrimSpace(h); h != "" {
			sites[links.Site(h)] = true
		}
	}
	return &sourceClient{
		http: &http.Client{
			Transport: &http.Transport{
				Proxy:                 nil, // a proxy would connect to the source instead of sourceControl
				DialContext:           dial,
				DisableCompression:    true, // ranges are of the file, not of a gzip of it
				TLSHandshakeTimeout:   10 * time.Second,
				ResponseHeaderTimeout: 15 * time.Second,
				IdleConnTimeout:       90 * time.Second, // as http.DefaultTransport; 0 keeps them for ever
			},
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		},
		deny:  deny,
		own:   sites,
		slots: newSlots(sourceSlots, hostSlots),
	}
}

// NewSourceClient is the source client of LINK_DENY_HOSTS_FILE,
// LINK_OWN_HOSTS and LINK_SOURCES_ALLOW_PRIVATE; it logs the start line of
// LINK_DENY_HOSTS_FILE, in the words of torrent-store.
func NewSourceClient(c *cli.Context) *sourceClient {
	deny := links.NewDenyFile(c.String(DenyHostsFileFlag), nil)
	if deny == nil {
		log.Info("link deny hosts: off, LINK_DENY_HOSTS_FILE is not set")
	} else {
		log.Infof("link deny hosts: %s, re-read every %v", deny.Path(), links.DenyReload)
	}
	return newSourceClient(deny, c.StringSlice(OwnHostsFlag), c.Bool(AllowPrivateFlag), nil)
}

// checkHop judges an address before a request to it, the first and every
// redirect target: "" or the class of the refusal. Hosts are compared by
// links.Site, so case and a trailing dot do not matter.
func (c *sourceClient) checkHop(u *url.URL) string {
	if u.Scheme != "http" && u.Scheme != "https" || u.User != nil || u.Hostname() == "" {
		return classRefused
	}
	if p := u.Port(); p != "" && p != "80" && p != "443" {
		return classRefused
	}
	if c.own[links.Site(u.Hostname())] {
		return classRefused
	}
	if c.deny.Denies(u.Hostname()) {
		return classOff
	}
	return ""
}

// fetch asks src for bytes [start, end] under src's validator, following up
// to maxRedirects redirects. With class "" resp is a 206 of exactly those
// bytes of that version, its body unread; the caller closes it. A slot of
// the hop's site is held from before its request until the body is closed;
// a hop onto another site trades it for one of that site, and none free is
// busy. fp's tail takes none: it runs under the slot of its chunk 0, or of
// the edge check's head, which waits for it. kind is what the request is for
// (chunk, exact, check, head, tail, or watch: a stats stream's check): it is
// counted with its outcome. A clip's request carries its locator's headers
// on every hop, and its cookie only on a hop onto the locator's host, over
// https: such a hop over http is denied before it is dialed (ruling R2).
func (c *sourceClient) fetch(ctx context.Context, kind string, src source, start, end int64) (resp *http.Response, class string) {
	gone := false // the reader left: unreachable to the caller, yet no failure of the source
	defer func() {
		if !gone {
			mt.upstream.WithLabelValues(kind, upstreamOutcome(class)).Inc()
		}
	}()
	u, err := url.Parse(src.URL)
	if err != nil {
		return nil, c.refuse("", 0, classRefused, nil) // err carries the address
	}
	h := http.Header{}
	if src.Loc != nil && src.Loc.header != nil { // a nil Header clones to nil
		h = src.Loc.header.Clone()
	}
	h.Set("Range", fmt.Sprintf("bytes=%d-%d", start, end))
	if h.Get("User-Agent") == "" {
		h.Set("User-Agent", sourceUA)
	}
	h.Set(hopHeader, "1")
	if links.Strong(src.ETag) {
		h.Set("If-Match", src.ETag)
	} else if src.MTime != "" {
		h.Set("If-Unmodified-Since", src.MTime)
	}
	site, release := "", func() {}
	defer func() {
		if resp == nil {
			release()
		}
	}()
	for hop := 0; ; hop++ {
		host := u.Hostname()
		if class = c.checkHop(u); class != "" {
			return nil, c.refuse(host, 0, class, nil)
		}
		if src.Whole && u.Scheme != "https" {
			return nil, c.refuse(host, 0, classRefused, nil)
		}
		hh := h.Clone()
		if l := src.Loc; l != nil && l.cookie != "" && strings.EqualFold(host, l.host) {
			if u.Scheme != "https" {
				return nil, c.refuse(host, 0, classDenied, nil)
			}
			hh.Set("Cookie", l.cookie)
		}
		if s := links.Site(host); s != site && kind != "tail" {
			release()
			next, ok := c.slots.try(s)
			if !ok {
				return nil, c.refuse(host, 0, classBusy, nil)
			}
			site, release = s, next
		}
		began := time.Now()
		resp, err = c.http.Do((&http.Request{Method: http.MethodGet, URL: u, Header: hh}).WithContext(ctx))
		if err == nil {
			mt.ttfb.Observe(time.Since(began).Seconds())
		} else {
			class = classUnreachable
			if gone = errors.Is(ctx.Err(), context.Canceled); gone {
				return nil, class
			}
			if errors.Is(err, errSourceAddress) {
				class = classRefused
			}
			return nil, c.refuse(host, 0, class, err)
		}
		if resp.StatusCode >= 300 && resp.StatusCode < 400 {
			_ = resp.Body.Close()
			loc := resp.Header.Get("Location")
			next, perr := u.Parse(loc)
			if hop == maxRedirects || loc == "" || perr != nil {
				return nil, c.refuse(host, resp.StatusCode, classRefused, nil)
			}
			u = next
			continue
		}
		if class = judge(resp, src, start, end); class != "" {
			_ = resp.Body.Close()
			return nil, c.refuse(host, resp.StatusCode, class, nil)
		}
		resp.Body = slotBody{resp.Body, release}
		return resp, ""
	}
}

// slotBody is a source's body that gives its slot back once closed.
type slotBody struct {
	io.ReadCloser
	release func()
}

func (b slotBody) Close() error {
	defer b.release()
	return b.ReadCloser.Close()
}

// judge is the class of an answer that is not a redirect: "" for a 206 of
// exactly [start, end] of a file of src.Size under src's validator; of a
// Whole src, for a 206 of all of an object of at most end+1 bytes from start,
// or a 200 (Range ignored) that says no more than end+1 bytes or no length:
// its reader caps the body at end+1 bytes.
func judge(resp *http.Response, src source, start, end int64) string {
	switch code := resp.StatusCode; {
	case code == http.StatusPartialContent:
	case code == http.StatusOK && src.Whole:
		if resp.ContentLength > end+1 {
			return classNoRange
		}
		return ""
	case code == http.StatusPreconditionFailed, code == http.StatusRequestedRangeNotSatisfiable:
		return classChanged
	case code == http.StatusNotFound, code == http.StatusGone:
		return classGone
	case code == http.StatusTooManyRequests:
		return classBusy
	case code >= 500:
		return classUnreachable
	case code >= 400:
		return classDenied
	default: // 200 and any other answer that is not the range
		return classNoRange
	}
	s, e, total, ok := contentRange(resp.Header.Get("Content-Range"))
	switch {
	case !ok:
		return classNoRange
	case src.Whole:
		if s != start || e != total-1 || total > end+1 {
			return classNoRange
		}
		return ""
	case total != src.Size:
		return classChanged
	case links.Strong(src.ETag) && resp.Header.Get("ETag") != src.ETag:
		return classChanged
	case !links.Strong(src.ETag) && resp.Header.Get("Last-Modified") != src.MTime:
		return classChanged
	case s != start || e != end:
		return classNoRange
	}
	return ""
}

// contentRange reads "bytes S-E/T" of a 206; an unknown total ("*") is not ok.
func contentRange(h string) (start, end, total int64, ok bool) {
	r, found := strings.CutPrefix(h, "bytes ")
	if !found {
		return 0, 0, 0, false
	}
	r, t, found := strings.Cut(r, "/")
	if !found {
		return 0, 0, 0, false
	}
	s, e, found := strings.Cut(r, "-")
	if !found {
		return 0, 0, 0, false
	}
	start, err1 := strconv.ParseInt(s, 10, 64)
	end, err2 := strconv.ParseInt(e, 10, 64)
	total, err3 := strconv.ParseInt(t, 10, 64)
	return start, end, total, err1 == nil && err2 == nil && err3 == nil
}

// refuse logs a refused read and returns its class. The line names the site
// of the hop (sourceDomain) and never the address or the host: a path or a
// query may be a secret, and a subdomain may be the user's own (a bucket, a
// hosting platform's tenant).
func (c *sourceClient) refuse(host string, status int, class string, err error) string {
	e := log.WithFields(log.Fields{"source": sourceDomain(host), "class": class, "status": status})
	if err != nil {
		e = e.WithError(cause(err))
	}
	e.Warn("refused a link source read")
	return class
}

// cause is the innermost error of err: url.Error around it carries the
// address, net.OpError the address connected to.
func cause(err error) error {
	for {
		next := errors.Unwrap(err)
		if next == nil {
			return err
		}
		err = next
	}
}

// Copied from torrent-web-seeder 8715643 server/services/tracker_dial.go:21-99.

// cgnatAddrs is the shared address space of RFC 6598 (carrier-grade NAT).
// netip has no predicate for it, and clusters and VPNs number their own
// networks out of it.
var cgnatAddrs = netip.MustParsePrefix("100.64.0.0/10")

// More ranges that are not on the internet and that netip has no predicate
// for: "this network" 0.0.0.0/8 (0.0.0.0 itself is unspecified), the reserved
// 240.0.0.0/4 with the limited broadcast 255.255.255.255 at its top, the
// deprecated IPv6 site-local fec0::/10, and the NAT64 local-use prefix
// 64:ff9b:1::/48 (RFC 8215). The last is refused whole rather than judged by
// the IPv4 address it carries: IANA marks the whole /48 as not globally
// reachable, and an operator may carve any prefix out of it, which puts the
// IPv4 address at a different offset (RFC 6052), so no one reading of it is
// right for every translator.
var (
	thisNetworkAddrs = netip.MustParsePrefix("0.0.0.0/8")
	reservedAddrs    = netip.MustParsePrefix("240.0.0.0/4")
	siteLocalAddrs   = netip.MustParsePrefix("fec0::/10")
	nat64LocalAddrs  = netip.MustParsePrefix("64:ff9b:1::/48")
)

// IPv6 addresses that carry an IPv4 address, which a NAT64 translator
// (RFC 6052) or a 6to4 relay (RFC 3056) connects to, and the deprecated
// IPv4-compatible form (RFC 4291). Each is judged as the IPv4 address it
// carries, read from the low 32 bits or, for 6to4, bits 16 to 48.
var (
	nat64Addrs     = netip.MustParsePrefix("64:ff9b::/96")
	sixToFourAddrs = netip.MustParsePrefix("2002::/16")
	v4CompatAddrs  = netip.MustParsePrefix("::/96")
)

// embeddedIPv4 returns the IPv4 address that a, an IPv6 address without a
// zone, carries, if it is one of the forms above.
func embeddedIPv4(a netip.Addr) (netip.Addr, bool) {
	b := a.As16()
	switch {
	case nat64Addrs.Contains(a), v4CompatAddrs.Contains(a):
		return netip.AddrFrom4([4]byte(b[12:16])), true
	case sixToFourAddrs.Contains(a):
		return netip.AddrFrom4([4]byte(b[2:6])), true
	}
	return netip.Addr{}, false
}

// nonPublicAddrClass names what kind of non-public address a is, or returns ""
// for a public one. An IPv4-mapped IPv6 address is judged as the IPv4 address
// it reaches, and so is every other IPv6 form that carries one.
func nonPublicAddrClass(a netip.Addr) string {
	// A zone does not change where an address leads, but netip's prefixes do
	// not match a zoned address, nor does IsUnspecified.
	a = a.Unmap().WithZone("")
	switch {
	case a.IsLoopback():
		return "loopback"
	case a.IsPrivate(): // RFC 1918, and fc00::/7 for IPv6
		return "private"
	case a.IsLinkLocalUnicast(): // 169.254.169.254, the cloud metadata address, is one
		return "link-local"
	case a.IsUnspecified():
		return "unspecified"
	case a.IsMulticast(): // link-local multicast included
		return "multicast"
	case cgnatAddrs.Contains(a):
		return "cgnat"
	case thisNetworkAddrs.Contains(a):
		return "this-network"
	case reservedAddrs.Contains(a):
		return "reserved"
	case siteLocalAddrs.Contains(a):
		return "site-local"
	case nat64LocalAddrs.Contains(a):
		return "nat64-local-use"
	}
	// After the checks above: :: and ::1 are in the IPv4-compatible prefix.
	if v4, ok := embeddedIPv4(a); ok {
		return nonPublicAddrClass(v4)
	}
	return ""
}

// sourceDomain is the site host (a URL's host, a port allowed) is on, for a
// log line: its registrable domain (eTLD+1 by the ICANN section of the public
// suffix list, lower case), or "ip" for an IP address. A hosting platform's
// suffix is the site: alice.github.io logs github.io. "" for no host or no
// registrable domain (localhost, co.uk). rest-api's link refusal line does
// the same (services/links.go linkSource).
func sourceDomain(host string) string {
	if h, _, err := net.SplitHostPort(host); err == nil {
		host = h
	}
	host = strings.TrimSuffix(strings.ToLower(strings.Trim(host, "[]")), ".")
	if host == "" {
		return ""
	}
	// A last label that starts with a digit makes the host IPv4 to a browser
	// (127.1, 10.0x1); no top-level domain does.
	last := host[strings.LastIndexByte(host, '.')+1:]
	if _, err := netip.ParseAddr(host); err == nil || last != "" && last[0] >= '0' && last[0] <= '9' {
		return "ip"
	}
	// A private suffix (r2.dev, github.io) gives its tenant to eTLD+1, and the
	// tenant is the user's: climb to an ICANN suffix or a single label, and
	// keep the one label before it.
	ps, icann := publicsuffix.PublicSuffix(host)
	for !icann && strings.Contains(ps, ".") {
		ps, icann = publicsuffix.PublicSuffix(ps[strings.IndexByte(ps, '.')+1:])
	}
	rest, ok := strings.CutSuffix(host, "."+ps)
	if l := rest[strings.LastIndexByte(rest, '.')+1:]; ok && l != "" {
		return l + "." + ps
	}
	return ""
}
