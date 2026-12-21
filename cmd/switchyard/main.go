// Command switchyard runs the gateway and its admin tasks.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net"
	"os"
	"os/signal"
	"syscall"
	"text/tabwriter"
	"time"

	"github.com/dimaland1/switchyard/internal/app"
	"github.com/dimaland1/switchyard/internal/config"
	"github.com/dimaland1/switchyard/internal/store"
)

const usage = `usage: switchyard <command> [flags]

commands:
  serve                       run the gateway
  migrate                     apply database migrations
  keys create -name N [-rpm R] [-daily-tokens T]
                              create an API key (printed once)
  keys list                   list API keys
  keys revoke -name N         revoke an API key

Every command takes -config (default switchyard.yaml).
`

func main() {
	if len(os.Args) < 2 {
		fmt.Fprint(os.Stderr, usage)
		os.Exit(2)
	}
	var err error
	switch os.Args[1] {
	case "serve":
		err = serve(os.Args[2:])
	case "migrate":
		err = migrate(os.Args[2:])
	case "keys":
		err = keys(os.Args[2:])
	case "-h", "--help", "help":
		fmt.Print(usage)
		return
	default:
		fmt.Fprintf(os.Stderr, "unknown command %q\n\n%s", os.Args[1], usage)
		os.Exit(2)
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "switchyard:", err)
		os.Exit(1)
	}
}

func newLogger(level string) *slog.Logger {
	var l slog.Level
	if err := l.UnmarshalText([]byte(level)); err != nil {
		l = slog.LevelInfo
	}
	return slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: l}))
}

func serve(args []string) error {
	fs := flag.NewFlagSet("serve", flag.ExitOnError)
	path := fs.String("config", "switchyard.yaml", "configuration file")
	_ = fs.Parse(args)

	cfg, err := config.Load(*path)
	if err != nil {
		return err
	}
	log := newLogger(cfg.LogLevel)
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	a, err := app.New(ctx, cfg, log)
	if err != nil {
		return err
	}
	ln, err := net.Listen("tcp", cfg.Listen)
	if err != nil {
		return err
	}
	var adminLn net.Listener
	if cfg.AdminListen != "" {
		if adminLn, err = net.Listen("tcp", cfg.AdminListen); err != nil {
			return err
		}
	}
	return a.Run(ctx, ln, adminLn)
}

func openStore(path string) (*store.Store, error) {
	cfg, err := config.Load(path)
	if err != nil {
		return nil, err
	}
	if cfg.Database.URL == "" {
		return nil, errors.New("database.url is not set in the configuration")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	st, err := store.Open(ctx, cfg.Database.URL)
	if err != nil {
		return nil, err
	}
	if cfg.Events.NATSURL != "" {
		st.EnableOutbox() // key changes become audit events
	}
	return st, nil
}

func migrate(args []string) error {
	fs := flag.NewFlagSet("migrate", flag.ExitOnError)
	path := fs.String("config", "switchyard.yaml", "configuration file")
	_ = fs.Parse(args)
	st, err := openStore(*path)
	if err != nil {
		return err
	}
	defer st.Close()
	applied, err := st.Migrate(context.Background())
	for _, m := range applied {
		fmt.Println("applied", m)
	}
	if err == nil && len(applied) == 0 {
		fmt.Println("schema up to date")
	}
	return err
}

func keys(args []string) error {
	if len(args) == 0 {
		return errors.New("keys: expected create, list or revoke")
	}
	fs := flag.NewFlagSet("keys "+args[0], flag.ExitOnError)
	path := fs.String("config", "switchyard.yaml", "configuration file")
	name := fs.String("name", "", "key name")
	rpm := fs.Int("rpm", 60, "requests per minute (0: unlimited)")
	daily := fs.Int64("daily-tokens", 0, "tokens per UTC day (0: unlimited)")
	_ = fs.Parse(args[1:])

	st, err := openStore(*path)
	if err != nil {
		return err
	}
	defer st.Close()
	ctx := context.Background()

	switch args[0] {
	case "create":
		if *name == "" {
			return errors.New("keys create: -name is required")
		}
		plain, k, err := st.CreateKey(ctx, *name, *rpm, *daily)
		if err != nil {
			return err
		}
		fmt.Fprintf(os.Stderr, "created key %q (id %d). It is shown only once:\n", k.Name, k.ID)
		fmt.Println(plain)
	case "list":
		ks, err := st.ListKeys(ctx)
		if err != nil {
			return err
		}
		tw := tabwriter.NewWriter(os.Stdout, 0, 4, 2, ' ', 0)
		_, _ = fmt.Fprintln(tw, "ID\tNAME\tPREFIX\tRPM\tDAILY TOKENS\tCREATED\tREVOKED")
		for _, k := range ks {
			revoked := "-"
			if k.RevokedAt != nil {
				revoked = k.RevokedAt.Format(time.RFC3339)
			}
			_, _ = fmt.Fprintf(tw, "%d\t%s\t%s…\t%d\t%d\t%s\t%s\n", k.ID, k.Name, k.Prefix, k.RPM, k.DailyTokenQuota,
				k.CreatedAt.Format(time.RFC3339), revoked)
		}
		return tw.Flush()
	case "revoke":
		if *name == "" {
			return errors.New("keys revoke: -name is required")
		}
		if err := st.RevokeKey(ctx, *name); err != nil {
			return err
		}
		fmt.Printf("revoked %q\n", *name)
	default:
		return fmt.Errorf("keys: unknown subcommand %q", args[0])
	}
	return nil
}
