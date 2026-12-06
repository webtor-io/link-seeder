// Copied from services/torrent_store.go, without the fallback env names
// (RegisterLinkResolverFlags) and the 50 MiB message size: a Locate reply is
// small.

package services

import (
	"context"
	"fmt"
	"sync"

	"github.com/pkg/errors"
	log "github.com/sirupsen/logrus"
	"github.com/urfave/cli"
	lrp "github.com/webtor-io/link-resolver/proto"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

const (
	LinkResolverLocalHostFlag = "link-resolver-local-host"
	LinkResolverLocalPortFlag = "link-resolver-local-port"
)

// RegisterLinkResolverFlags: one env name a flag. Kubernetes also sets
// LINK_RESOLVER_LOCAL_PORT=tcp://… and the cluster Service's
// LINK_RESOLVER_SERVICE_HOST, and urfave/cli reads the first name set: the
// former ahead of the port's fails the start, the latter after the host's
// sends clips to another node in a pod made before link-resolver-local.
func RegisterLinkResolverFlags(f []cli.Flag) []cli.Flag {
	return append(f,
		cli.StringFlag{
			Name:   LinkResolverLocalHostFlag,
			Usage:  "link-resolver host of this node (Service link-resolver-local); clips are off without it",
			EnvVar: "LINK_RESOLVER_LOCAL_SERVICE_HOST",
		},
		cli.IntFlag{
			Name:   LinkResolverLocalPortFlag,
			Usage:  "link-resolver port of this node",
			Value:  50051,
			EnvVar: "LINK_RESOLVER_LOCAL_SERVICE_PORT",
		},
	)
}

// LinkResolver is link-resolver of this node (Service link-resolver-local,
// internalTrafficPolicy Local): a clip is extracted and read from one
// address. The shape of TorrentStore (services/torrent_store.go).
type LinkResolver struct {
	host   string
	port   int
	mux    sync.Mutex
	conn   *grpc.ClientConn
	cl     lrp.LinkResolverClient
	err    error
	inited bool
}

// NewLinkResolver is nil without LINK_RESOLVER_LOCAL_SERVICE_HOST: every clip
// read then answers 424 off.
func NewLinkResolver(c *cli.Context) *LinkResolver {
	host, port := c.String(LinkResolverLocalHostFlag), c.Int(LinkResolverLocalPortFlag)
	if host == "" {
		log.Info("clips: off, LINK_RESOLVER_LOCAL_SERVICE_HOST is not set")
		return nil
	}
	log.Infof("clips: on, link-resolver-local %s:%d", host, port)
	return &LinkResolver{host: host, port: port}
}

func (r *LinkResolver) get() (lrp.LinkResolverClient, error) {
	log.Info("initializing LinkResolverClient")
	addr := fmt.Sprintf("%s:%d", r.host, r.port)
	conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	r.conn = conn
	if err != nil {
		return nil, errors.Wrapf(err, "failed to dial link resolver addr=%v", addr)
	}
	return lrp.NewLinkResolverClient(r.conn), nil
}

func (r *LinkResolver) Get() (lrp.LinkResolverClient, error) {
	r.mux.Lock()
	defer r.mux.Unlock()
	if r.inited {
		return r.cl, r.err
	}
	r.cl, r.err = r.get()
	r.inited = true
	return r.cl, r.err
}

// Locate asks the resolver where the file of a clip's format is now.
func (r *LinkResolver) Locate(ctx context.Context, in *lrp.LocateRequest) (*lrp.LocateReply, error) {
	cl, err := r.Get()
	if err != nil {
		return nil, err
	}
	return cl.Locate(ctx, in)
}

// Close is safe on nil.
func (r *LinkResolver) Close() {
	if r != nil && r.conn != nil {
		_ = r.conn.Close()
	}
}
