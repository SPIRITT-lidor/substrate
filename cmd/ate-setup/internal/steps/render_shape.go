package steps

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"regexp"
	"strings"

	"go.ate.dev/substrate/cmd/ate-setup/internal/images"
	"go.ate.dev/substrate/cmd/ate-setup/internal/kube"
)

var shapeDigest = regexp.MustCompile(`^sha256:[0-9a-f]{64}$`)

// RenderSystemShape uses the live control-plane and egress renderers, with a
// closed image lock and a symbolic source instead of the live Secret hash.
func (e *Env) RenderSystemShape(ctx context.Context, lockPath string, out io.Writer) error {
	if !e.Cfg.Images.IsPrebuilt() || strings.Contains(e.Cfg.Images.Tag, "@") {
		return fmt.Errorf("render-system-shape requires a repository and unqualified image tag")
	}
	lock, err := os.ReadFile(lockPath)
	if err != nil {
		return err
	}
	digests := make(map[string]string)
	for _, line := range strings.Fields(string(lock)) {
		ref, digest, ok := strings.Cut(line, "@")
		if !ok || !shapeDigest.MatchString(digest) || !strings.HasPrefix(ref, e.Cfg.Images.Repo+"/") || digests[ref] != "" {
			return fmt.Errorf("invalid or repeated image lock entry")
		}
		digests[ref] = digest
	}
	e.resolver = images.NewPrebuilt(e.Cfg.Images, func(_ context.Context, ref string) (string, error) {
		if digest := digests[ref]; digest != "" {
			return digest, nil
		}
		return "", fmt.Errorf("no locked digest for %s", ref)
	})
	bundle, err := e.renderSystemManifests(ctx)
	if err != nil {
		return err
	}
	providers, err := e.Cfg.CredentialProviders()
	if err != nil {
		return err
	}
	egress, err := e.renderAtenetEgressManifest(ctx, providers)
	if err != nil {
		return err
	}
	objects, err := kube.DecodeManifestBytes(bundle)
	if err != nil {
		return err
	}
	if err := e.configureAPIServerManifest(objects); err != nil {
		return err
	}
	if err := stampAPIServerEnvHash(objects, "<secret:ate-system/ate-api-server-secret-envvars#all-keys>"); err != nil {
		return err
	}
	egressObjects, err := kube.DecodeManifestBytes(egress)
	if err != nil {
		return err
	}
	return json.NewEncoder(out).Encode(append(objects, egressObjects...))
}
