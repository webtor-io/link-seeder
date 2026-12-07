package main

import (
	log "github.com/sirupsen/logrus"
	"github.com/urfave/cli"
	cs "github.com/webtor-io/common-services"
	s "github.com/webtor-io/link-seeder/services"
)

func configure(app *cli.App) {
	app.Flags = cs.RegisterProbeFlags([]cli.Flag{})
	app.Flags = cs.RegisterPprofFlags(app.Flags)
	app.Flags = cs.RegisterPromFlags(app.Flags)
	app.Flags = s.RegisterWebFlags(app.Flags)
	app.Flags = s.RegisterSeederFlags(app.Flags)
	app.Flags = s.RegisterSourceFlags(app.Flags)
	app.Flags = s.RegisterCacheFlags(app.Flags)
	app.Flags = s.RegisterTorrentStoreFlags(app.Flags)
	app.Flags = s.RegisterLinkResolverFlags(app.Flags)
	app.Action = run
}

func run(c *cli.Context) error {
	var services []cs.Servable

	// Setting TouchMap
	touchMap := s.NewTouchMap(c)

	// Setting source client and cache switch
	sourceClient := s.NewSourceClient(c)
	cacheSwitch := s.NewCacheSwitch(c)

	// Setting TorrentStore
	torrentStore := s.NewTorrentStore(c)
	defer torrentStore.Close()

	// Setting LinkStoreMap (nil without TORRENT_STORE_SERVICE_HOST)
	linkStoreMap := s.NewLinkStoreMap(torrentStore)

	// Setting LinkResolver (nil without LINK_RESOLVER_LOCAL_SERVICE_HOST)
	linkResolver := s.NewLinkResolver(c)
	defer linkResolver.Close()

	// Setting LinkSeeder
	linkSeeder, err := s.NewLinkSeeder(c, touchMap, linkStoreMap, sourceClient, cacheSwitch, linkResolver)
	if err != nil {
		return err
	}
	// It sweeps the temp files of chunk downloads a killed pod left behind.
	services = append(services, linkSeeder)
	defer linkSeeder.Close()

	// Setting Web
	web := s.NewWeb(c, linkSeeder)
	services = append(services, web)
	defer func() { linkSeeder.CloseStats(); web.Close() }()

	// Setting Probe
	probe := cs.NewProbe(c)
	if probe != nil {
		services = append(services, probe)
		defer probe.Close()
	}

	// Setting Prom
	prom := cs.NewProm(c)
	if prom != nil {
		services = append(services, prom)
		defer prom.Close()
	}

	// Setting Pprof
	pprof := cs.NewPprof(c)
	if pprof != nil {
		services = append(services, pprof)
		defer pprof.Close()
	}

	// Setting Serve
	serve := cs.NewServe(services...)

	// And SERVE!
	err = serve.Serve()
	if err != nil {
		log.WithError(err).Error("got server error")
	}
	return err
}
