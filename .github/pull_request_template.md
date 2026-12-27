## Linked Issue
Closes #

## Summary of Changes
- 

## Pre-Merge Verification Checklist
- [ ] No plaintext secrets, tokens, or `kubeconfig` credentials committed
- [ ] `go vet ./...` and `go test -v -race ./...` pass
- [ ] Container image passes `Trivy` `CRITICAL` CVE gate
- [ ] Kubernetes manifests pass `kubectl apply --dry-run=server`

