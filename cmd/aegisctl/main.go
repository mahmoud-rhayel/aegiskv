// Command aegisctl is the AegisKV operator CLI: data access, cluster
// status, benchmarks, chaos actions and credential bootstrap.
package main

import (
	"fmt"
	"os"
	"strings"

	"github.com/spf13/cobra"
	"github.com/spf13/pflag"
)

var version = "dev"

type globals struct {
	endpoints     string
	httpEndpoints string
	ca, cert, key string
	token         string
	tokenFile     string
	output        string
}

func bindEnv(fs *pflag.FlagSet) {
	fs.VisitAll(func(f *pflag.Flag) {
		if f.Changed {
			return
		}
		if v, ok := os.LookupEnv("AEGIS_" + strings.ToUpper(strings.ReplaceAll(f.Name, "-", "_"))); ok {
			_ = fs.Set(f.Name, v)
		}
	})
}

func main() {
	if err := newRoot().Execute(); err != nil {
		fmt.Fprintln(os.Stderr, "aegisctl:", err)
		os.Exit(1)
	}
}

// newRoot builds the command tree.
func newRoot() *cobra.Command {
	g := &globals{}
	root := &cobra.Command{
		Use:   "aegisctl",
		Short: "Operate an AegisKV cluster",
		Long: `aegisctl talks to AegisKV over mutual TLS with a bearer token.

Defaults point at the credentials created by "aegisctl certs init --out certs"
(or copied from the Docker deployment with "make creds"). Every flag can be
set through AEGIS_<FLAG>, e.g. AEGIS_ENDPOINTS or AEGIS_TOKEN_FILE.
Prefer --token-file over --token: command-line arguments are visible to
other local users.`,
		SilenceUsage:  true,
		SilenceErrors: true,
		Version:       version,
		PersistentPreRun: func(cmd *cobra.Command, _ []string) {
			bindEnv(cmd.Flags())
			bindEnv(cmd.InheritedFlags())
		},
	}
	pf := root.PersistentFlags()
	pf.StringVar(&g.endpoints, "endpoints", "127.0.0.1:7001,127.0.0.1:7002,127.0.0.1:7003,127.0.0.1:7004,127.0.0.1:7005", "gRPC client endpoints, comma separated")
	pf.StringVar(&g.httpEndpoints, "http-endpoints", "https://127.0.0.1:8441,https://127.0.0.1:8442,https://127.0.0.1:8443,https://127.0.0.1:8444,https://127.0.0.1:8445", "HTTPS gateway endpoints for chaos commands, in node-id order")
	pf.StringVar(&g.ca, "ca", "certs/admin/ca.crt", "CA certificate")
	pf.StringVar(&g.cert, "cert", "certs/admin/client.crt", "client certificate")
	pf.StringVar(&g.key, "key", "certs/admin/client.key", "client private key")
	pf.StringVar(&g.token, "token", "", "bearer token (prefer --token-file)")
	pf.StringVar(&g.tokenFile, "token-file", "certs/admin/admin.token", "file containing the bearer token")
	pf.StringVarP(&g.output, "output", "o", "text", "output format: text or json")

	root.AddCommand(
		putCmd(g), getCmd(g), delCmd(g), scanCmd(g), statusCmd(g),
		benchCmd(g), chaosCmd(g), certsCmd(), tokenCmd(), keysCmd(),
	)
	return root
}
