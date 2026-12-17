package main

import (
	"errors"
	"fmt"
	"os"
	"time"

	"github.com/spf13/cobra"

	"github.com/mahmoud-rhayel/aegiskv/internal/auth"
	"github.com/mahmoud-rhayel/aegiskv/internal/certgen"
	"github.com/mahmoud-rhayel/aegiskv/internal/fsutil"
	"github.com/mahmoud-rhayel/aegiskv/internal/seal"
)

func certsCmd() *cobra.Command {
	cmd := &cobra.Command{Use: "certs", Short: "Development PKI"}
	var o certgen.Options
	var owner string
	var serviceOwners []string
	initCmd := &cobra.Command{
		Use:   "init",
		Short: "Create a dev CA, node and client certificates, API tokens and an encryption keyring",
		Long: `Create every credential a local cluster needs, one directory per consumer.

The output contains PRIVATE KEYS and TOKENS. It is ignored by git (/certs/)
and must never be committed. For production, issue certificates from your
own PKI with the same SPIFFE-style URI SANs:
  spiffe://aegiskv.local/node/<id>  and  spiffe://aegiskv.local/client/<name>`,
		RunE: func(_ *cobra.Command, _ []string) error {
			var err error
			if o.Owner, err = certgen.ParseOwner(owner); err != nil {
				return err
			}
			o.ServiceOwners = map[string]certgen.Owner{}
			for _, so := range serviceOwners {
				dir, ow, err := certgen.ParseServiceOwner(so)
				if err != nil {
					return err
				}
				o.ServiceOwners[dir] = ow
			}
			res, err := certgen.Init(o)
			if err != nil {
				return err
			}
			if res.Skipped {
				fmt.Printf("credentials already present in %s; leaving them untouched\n", res.Dir)
				return nil
			}
			fmt.Printf("credentials written to %s (CA, %d nodes, admin/dashboard/prometheus clients, tokens, keyring)\n", res.Dir, o.Nodes)
			return nil
		},
	}
	f := initCmd.Flags()
	f.StringVar(&o.Out, "out", "certs", "output directory")
	f.IntVar(&o.Nodes, "nodes", 5, "number of nodes")
	f.StringSliceVar(&o.NodeHosts, "node-hosts", []string{"aegis-{id}", "localhost", "127.0.0.1"}, "SANs for node certificates ({id} is replaced)")
	f.DurationVar(&o.Validity, "validity", 365*24*time.Hour, "certificate validity")
	f.BoolVar(&o.IfMissing, "if-missing", false, "do nothing if credentials already exist")
	f.BoolVar(&o.Encryption, "encryption", true, "generate an AES-256-GCM keyring for encryption at rest")
	f.StringVar(&owner, "owner", "", "chown service material to uid:gid (requires root)")
	f.StringArrayVar(&serviceOwners, "service-owner", nil, "override the owner of one directory, as dir=uid:gid (repeatable; requires root)")
	cmd.AddCommand(initCmd)
	return cmd
}

func tokenCmd() *cobra.Command {
	cmd := &cobra.Command{Use: "token", Short: "Manage API tokens"}
	var file, name, role string
	var ttl time.Duration
	create := &cobra.Command{
		Use:   "create",
		Short: "Create a token, store its hash and print the token once",
		RunE: func(_ *cobra.Command, _ []string) error {
			r, err := auth.ParseRole(role)
			if err != nil {
				return err
			}
			f := &auth.File{}
			if _, err := os.Stat(file); err == nil {
				if f, err = auth.ReadFile(file); err != nil {
					return err
				}
			} else if !errors.Is(err, os.ErrNotExist) {
				return err
			}
			tok, rec, err := auth.NewToken(name, r, ttl)
			if err != nil {
				return err
			}
			f.Tokens = append(f.Tokens, rec)
			if err := auth.WriteFile(file, f, 0o600); err != nil {
				return err
			}
			fmt.Fprintf(os.Stderr, "token %s (%s, role %s) added to %s; it is shown only once:\n", rec.ID, name, r, file)
			fmt.Println(tok)
			return nil
		},
	}
	create.Flags().StringVar(&file, "file", "tokens.json", "token file read by the nodes")
	create.Flags().StringVar(&name, "name", "", "token owner name")
	create.Flags().StringVar(&role, "role", "readonly", "admin, readwrite or readonly")
	create.Flags().DurationVar(&ttl, "ttl", 0, "expiry (0 = never)")
	_ = create.MarkFlagRequired("name")

	var revokeFile, id string
	revoke := &cobra.Command{
		Use:   "revoke",
		Short: "Remove a token by id (nodes pick up the change within 10s)",
		RunE: func(_ *cobra.Command, _ []string) error {
			f, err := auth.ReadFile(revokeFile)
			if err != nil {
				return err
			}
			kept := f.Tokens[:0]
			for _, t := range f.Tokens {
				if t.ID != id {
					kept = append(kept, t)
				}
			}
			if len(kept) == len(f.Tokens) {
				return fmt.Errorf("token %s not found", id)
			}
			f.Tokens = kept
			if err := auth.WriteFile(revokeFile, f, 0o600); err != nil {
				return err
			}
			fmt.Printf("token %s revoked\n", id)
			return nil
		},
	}
	revoke.Flags().StringVar(&revokeFile, "file", "tokens.json", "token file")
	revoke.Flags().StringVar(&id, "id", "", "token id (the 12 hex characters after aegis_)")
	_ = revoke.MarkFlagRequired("id")
	cmd.AddCommand(create, revoke)
	return cmd
}

func keysCmd() *cobra.Command {
	cmd := &cobra.Command{Use: "keys", Short: "Manage the encryption-at-rest keyring"}
	var out string
	gen := &cobra.Command{
		Use:   "generate",
		Short: "Create a new AES-256-GCM keyring",
		RunE: func(_ *cobra.Command, _ []string) error {
			if _, err := os.Stat(out); err == nil {
				return fmt.Errorf("%s exists; refusing to overwrite (use keys rotate)", out)
			}
			kr, err := seal.GenerateKeyring()
			if err != nil {
				return err
			}
			raw, err := seal.MarshalKeyring(kr)
			if err != nil {
				return err
			}
			if err := fsutil.WriteFileAtomic(out, raw, 0o600); err != nil {
				return err
			}
			fmt.Printf("keyring written to %s (active key %d)\n", out, kr.ActiveID())
			return nil
		},
	}
	gen.Flags().StringVar(&out, "out", "keys.json", "keyring file")
	var file string
	rotate := &cobra.Command{
		Use:   "rotate",
		Short: "Add a new active key; old keys stay to decrypt existing data",
		RunE: func(_ *cobra.Command, _ []string) error {
			kr, err := seal.LoadKeyringFile(file)
			if err != nil {
				return err
			}
			next, err := kr.Rotate()
			if err != nil {
				return err
			}
			raw, err := seal.MarshalKeyring(next)
			if err != nil {
				return err
			}
			if err := fsutil.WriteFileAtomic(file, raw, 0o600); err != nil {
				return err
			}
			fmt.Printf("rotated: active key is now %d (restart nodes to start sealing with it)\n", next.ActiveID())
			return nil
		},
	}
	rotate.Flags().StringVar(&file, "file", "keys.json", "keyring file")
	cmd.AddCommand(gen, rotate)
	return cmd
}
