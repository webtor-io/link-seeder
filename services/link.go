package services

import (
	"encoding/json"
	"errors"
	"net/http"
	"time"

	"github.com/webtor-io/torrent-store/links"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// link is what a read needs of a descriptor.
type link struct {
	ID, Name, Type string
	VK8            string // the first 8 hex of the version key: names this version's chunks
	FP             string
	Src            source
	NoStore        bool
	MaxAge         time.Duration
}

var (
	// errLinkVersion: a descriptor of a format version or kind this build
	// does not read (a rollback below the writer, a clip before Э4).
	errLinkVersion = errors.New("link descriptor of an unknown version or kind")
	// errLinkMismatch: the descriptor is not a valid one of its ID.
	errLinkMismatch = errors.New("link descriptor does not match its id")
	// errNoStore: TORRENT_STORE_SERVICE_HOST is not set.
	errNoStore = errors.New("link store is not set")
)

// newLink reads desc, the descriptor stored under id. The version and kind
// are read loosely first: links.Parse refuses a newer format's fields as
// invalid, and a rollback must read as links off, not as a broken record.
func newLink(id string, desc []byte) (*link, error) {
	var head struct {
		V int
		K string
	}
	if err := json.Unmarshal(desc, &head); err != nil {
		return nil, errLinkMismatch
	}
	if head.V != 1 || head.K != links.KindDirect {
		return nil, errLinkVersion
	}
	d, err := links.Parse(desc)
	if err != nil {
		return nil, errLinkMismatch
	}
	if err := links.Verify(id, d); err != nil {
		return nil, errLinkMismatch
	}
	l := &link{
		ID:   id,
		Name: d.Name,
		Type: d.Type,
		VK8:  links.VersionKey(d.Size, links.Validator(d.ETag, d.MTime), d.Type)[:8],
		FP:   d.FP,
		Src:  source{URL: d.Src, Size: d.Size, MTime: d.MTime},
	}
	if links.Strong(d.ETag) {
		l.Src.ETag = d.ETag
	}
	if d.CC != nil {
		l.NoStore = d.CC.NoStore
		l.MaxAge = time.Duration(d.CC.MaxAge) * time.Second
	}
	return l, nil
}

// verdictOf is the answer to a read whose descriptor could not be had.
// torrent-store's refusals: NotFound is a plain 404; PermissionDenied is a ban
// or the stoplist, unless its ErrorInfo says host_denied (LINK_DENY_HOSTS),
// which is links off; Unimplemented is a store below PullLink;
// InvalidArgument is a record that failed the store's own Verify, for good.
// Anything else is a failure of the store or abuse-store: 424 verdict, not
// 503, which THP would send to the next pod.
func verdictOf(err error) (int, string) {
	switch {
	case errors.Is(err, errNoStore), errors.Is(err, errLinkVersion):
		return http.StatusFailedDependency, classOff
	case errors.Is(err, errLinkMismatch):
		return http.StatusNotFound, classRefused
	}
	st, _ := status.FromError(err) // through errors.Wrap of the store client
	switch st.Code() {
	case codes.NotFound:
		return http.StatusNotFound, ""
	case codes.PermissionDenied:
		if hostDeniedIn(st) {
			return http.StatusFailedDependency, classOff
		}
		return http.StatusNotFound, classBlocked
	case codes.Unimplemented:
		return http.StatusFailedDependency, classOff
	case codes.InvalidArgument:
		return http.StatusNotFound, classRefused
	}
	return http.StatusFailedDependency, classVerdict
}

// storeClass is the class of a verdict refused with err: verdictOf's, refused
// for no record (404 like it).
func storeClass(err error) string {
	if _, class := verdictOf(err); class != "" {
		return class
	}
	return classRefused
}

// hostDeniedIn reports whether st carries torrent-store's ErrorInfo of
// host_denied.
func hostDeniedIn(st *status.Status) bool {
	for _, d := range st.Details() {
		if e, ok := d.(*errdetails.ErrorInfo); ok && e.GetDomain() == "torrent-store" && e.GetReason() == "host_denied" {
			return true
		}
	}
	return false
}
