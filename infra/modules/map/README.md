# map

The forecast web map (`web/map/`) on Cloud Run behind IAP.

- **Artifact Registry** repository `<project>-<env>-web` for the images (keeps the 10 newest, deletes the rest after 30 days).
- **Cloud Run** service `<project>-<env>-map`: scales to zero, runs as the `map` account, which can read only
  `latest/` of the serving bucket (granted in `modules/iam`). `iap_enabled` needs the `google-beta` provider in 6.x.
- **Access**: the IAP service agent is the only invoker; people need `roles/iap.httpsResourceAccessor` on the service
  (`viewer_members`, or by hand: see `infra/README.md`).
- **Deploy**: Terraform creates the service with a placeholder image and ignores later image changes; the
  `map` workflow pushes `web/map/` as an image and rolls it out (the deploy account may push to this repository,
  roll out this service and act as its runtime account, nothing else).
