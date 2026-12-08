// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

package contract

import (
	"bytes"
	"errors"
	"io"
	"os"
	"slices"
	"strings"
	"testing"

	"go.yaml.in/yaml/v4"
)

const (
	mtlfManifest     = "../../deploy/mtlf/mtlf.yaml"
	mtlfMongoDir     = "../../deploy/mtlf/mongodb/"
	mtlfURLSecret    = "nwdaf-mtlf-mongodb-url"
	nwdafURLSecret   = "nwdaf-mongodb-url" // the NWDAF's own readWrite user: never the MTLF's
	mtlfMongoURLPath = "/etc/nwdaf/mongodb"
)

type k8sDoc struct {
	Kind     string `yaml:"kind"`
	Metadata struct {
		Name string `yaml:"name"`
	} `yaml:"metadata"`
	Spec struct {
		Template struct {
			Spec struct {
				Containers []struct {
					Args         []string `yaml:"args"`
					Env          []k8sEnv `yaml:"env"`
					VolumeMounts []struct {
						Name      string `yaml:"name"`
						MountPath string `yaml:"mountPath"`
					} `yaml:"volumeMounts"`
				} `yaml:"containers"`
				Volumes []struct {
					Name   string `yaml:"name"`
					Secret *struct {
						SecretName string `yaml:"secretName"`
					} `yaml:"secret"`
				} `yaml:"volumes"`
			} `yaml:"spec"`
		} `yaml:"template"`
	} `yaml:"spec"`
}

type k8sEnv struct {
	Name      string `yaml:"name"`
	Value     string `yaml:"value"`
	ValueFrom *struct {
		SecretKeyRef *struct {
			Name string `yaml:"name"`
		} `yaml:"secretKeyRef"`
	} `yaml:"valueFrom"`
}

func k8sDocs(t *testing.T, path string) []k8sDoc {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var out []k8sDoc
	dec := yaml.NewDecoder(bytes.NewReader(b))
	for {
		var d k8sDoc
		if err := dec.Decode(&d); errors.Is(err, io.EOF) {
			return out
		} else if err != nil {
			t.Fatalf("%s: %v", path, err)
		}
		out = append(out, d)
	}
}

// TestMTLFManifestUsesItsOwnMongoUser: deploy/mtlf/mtlf.yaml gives the MTLF its own least-privilege
// MongoDB URL (user nwdaf-mtlf, find on nwdaf.agg_series only; deploy/mtlf/mongodb), never the
// NWDAF's readWrite URL, and does not lift the MTLF's own credential check. It also keeps the
// configured training pause and manual promotion.
func TestMTLFManifestUsesItsOwnMongoUser(t *testing.T) {
	raw, err := os.ReadFile(mtlfManifest)
	if err != nil {
		t.Fatal(err)
	}
	for _, line := range strings.Split(string(raw), "\n") {
		if code, _, _ := strings.Cut(line, "#"); strings.Contains(code, nwdafURLSecret) && !strings.Contains(code, mtlfURLSecret) {
			t.Errorf("the MTLF manifest references the NWDAF's own Secret %s: %s", nwdafURLSecret, strings.TrimSpace(line))
		}
	}
	found := false
	for _, d := range k8sDocs(t, mtlfManifest) {
		if d.Kind != "Deployment" || d.Metadata.Name != "nwdaf-mtlf" {
			continue
		}
		found = true
		pod := d.Spec.Template.Spec
		secretOf := map[string]string{}
		for _, v := range pod.Volumes {
			if v.Secret != nil {
				secretOf[v.Name] = v.Secret.SecretName
			}
		}
		mounted := false
		for _, c := range pod.Containers {
			for _, m := range c.VolumeMounts {
				if m.MountPath == mtlfMongoURLPath {
					mounted = true
					if secretOf[m.Name] != mtlfURLSecret {
						t.Errorf("%s comes from Secret %q, want %s", mtlfMongoURLPath, secretOf[m.Name], mtlfURLSecret)
					}
				}
			}
			if slices.Contains(c.Args, "--allow-broad-db-credentials") {
				t.Error("the manifest lifts the MTLF's credential check (--allow-broad-db-credentials)")
			}
			if slices.Contains(c.Args, "--auto-promote") {
				t.Error("the manifest enables automatic promotion")
			}
			if i := slices.Index(c.Args, "--history-since"); i < 0 || i+1 >= len(c.Args) || c.Args[i+1] != "2100-01-01T00:00:00Z" {
				t.Error("the manifest no longer pauses training (--history-since 2100-01-01T00:00:00Z)")
			}
		}
		if !mounted {
			t.Errorf("no MongoDB URL mounted at %s", mtlfMongoURLPath)
		}
	}
	if !found {
		t.Fatal("no Deployment nwdaf-mtlf in the manifest")
	}
}

// TestMTLFRoleJobsTakePasswordsFromSecrets: the provisioning Jobs never carry a password value.
func TestMTLFRoleJobsTakePasswordsFromSecrets(t *testing.T) {
	for _, f := range []string{"role-apply-job.yaml", "role-verify-job.yaml"} {
		for _, d := range k8sDocs(t, mtlfMongoDir+f) {
			for _, c := range d.Spec.Template.Spec.Containers {
				for _, e := range c.Env {
					if !strings.Contains(e.Name, "PW") && !strings.Contains(e.Name, "PASSWORD") {
						continue
					}
					if e.Value != "" || e.ValueFrom == nil || e.ValueFrom.SecretKeyRef == nil {
						t.Errorf("%s: %s is not taken from a Secret", f, e.Name)
					}
				}
			}
		}
	}
}
