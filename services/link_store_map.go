package services

import (
	"context"
	"sync"
	"time"

	"github.com/pkg/errors"
	log "github.com/sirupsen/logrus"
	"github.com/webtor-io/lazymap"
	ts "github.com/webtor-io/torrent-store/proto"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const (
	// linkStoreTTL bounds how long a ban or a host denial takes to reach the
	// bytes: a verdict is kept this long, an error not at all.
	linkStoreTTL      = 30 * time.Second
	linkStoreCapacity = 1000
	pullLinkTimeout   = 5 * time.Second
)

// LinkStoreMap is the descriptors of links by ID, from torrent-store's
// PullLink. The shape of torrent-web-seeder 8715643
// server/services/torrent_store_map.go:15-61.
type LinkStoreMap struct {
	*lazymap.LazyMap[*link]
	ts *TorrentStore
	// pull asks the store for the descriptor of id; tests replace it.
	pull       func(ctx context.Context, id string) ([]byte, error)
	noPullLink sync.Once
}

// NewLinkStoreMap is nil without a store host: every link read then answers
// 424 off.
func NewLinkStoreMap(ts *TorrentStore) *LinkStoreMap {
	if ts.host == "" {
		log.Info("link store: off, TORRENT_STORE_SERVICE_HOST is not set (every link read answers 424 off)")
		return nil
	}
	s := newLinkStoreMap(linkStoreTTL)
	s.ts = ts
	s.pull = s.pullLink
	return s
}

func newLinkStoreMap(expire time.Duration) *LinkStoreMap {
	return &LinkStoreMap{
		LazyMap: lazymap.New[*link](&lazymap.Config{Capacity: linkStoreCapacity, Expire: expire}),
	}
}

func (s *LinkStoreMap) pullLink(ctx context.Context, id string) ([]byte, error) {
	c, err := s.ts.Get()
	if err != nil {
		return nil, errors.Wrap(err, "failed to get torrent store client")
	}
	// Internal: the map is shared by every viewer of the ID, and THP has
	// decided each viewer's access already.
	r, err := c.PullLink(ctx, &ts.PullLinkRequest{Id: id, Caller: &ts.Caller{Internal: true}})
	if err != nil {
		return nil, errors.Wrap(err, "failed to pull link from the torrent store")
	}
	return r.GetDescriptor_(), nil
}

func (s *LinkStoreMap) get(id string) (*link, error) {
	ctx, cancel := context.WithTimeout(context.Background(), pullLinkTimeout)
	defer cancel()
	b, err := s.pull(ctx, id)
	if err != nil {
		if status.Code(err) == codes.Unimplemented {
			s.noPullLink.Do(func() { log.Warn("torrent-store has no PullLink, links are off") })
		}
		return nil, err
	}
	return newLink(id, b)
}

// Get is the link of id; errNoStore on a nil map.
func (s *LinkStoreMap) Get(id string) (*link, error) {
	if s == nil {
		return nil, errNoStore
	}
	return s.LazyMap.Get(id, func() (*link, error) {
		return s.get(id)
	})
}
