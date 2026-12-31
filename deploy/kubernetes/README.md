# Malachi on Kubernetes

A worked example of a **3-node CP cluster** with **rack (zone) aware placement**, in one manifest
([`malachi.yaml`](malachi.yaml)). It ties together the log control plane over `ra`, libcluster node
discovery, and the failure-domain placement guarantee.

## Why these choices

Malachi's control plane is **Raft** (`ra`), which needs **stable node identities**. That drives the shape:

- **StatefulSet**, not Deployment: each pod gets a stable name (`malachi-0/1/2`), stable DNS, and a stable
  `PersistentVolume`, so a restarted pod rejoins its Raft groups as the *same* member.
- **Headless Service** (`malachi-headless`, `clusterIP: None`), publishes per-pod DNS
  (`malachi-0.malachi-headless.<ns>.svc.cluster.local`) for Erlang distribution and the `ra` peer set.
  `publishNotReadyAddresses: true` lets peers resolve each other *during* cluster formation, before Ready.
- **Static peer set** (`MALACHI_LOG_NODES` = the three pod DNS names), idiomatic for a fixed-size CP
  cluster (this is how RabbitMQ and friends do it), and the node names match `RELEASE_NODE` exactly.
- **libcluster, `epmd` strategy**. Connectivity only: it keeps the (already-known) peers connected over
  Erlang distribution. It reuses `MALACHI_LOG_NODES`, so no extra config and no Kubernetes-API RBAC.
  (The `kubernetes` strategy is available for dynamic, autoscaling deployments, see the note below.)
- **`podManagementPolicy: Parallel`**: the three pods start together so the Raft cluster forms with a
  quorum instead of waiting pod-by-pod.
- **PodDisruptionBudget `minAvailable: 2`**: keeps a Raft majority through drains and rollouts.

### Rack-aware placement

Segment replicas should span distinct failure domains (zones). Two pieces make that real:

1. **`topologySpreadConstraints`** on `topology.kubernetes.io/zone` spread the pods across zones.
2. An **init container** reads each pod's node zone label (via a least-privilege `get nodes` ClusterRole)
   and the main container folds it into `MALACHI_LOG_ATTRIBUTES=zone=<zone>`. With
   `MALACHI_LOG_SPREAD_BY=zone`, placement then spreads replicas across zones, and
   `MALACHI_LOG_MIN_DOMAINS=2` requires each segment to span two zones. The policy is `soft` (best-effort,
   violations are surfaced as the `malachi_domain_violations` metric); set it to `hard` to *reject* a
   produce that cannot span two zones.

## Deploy

1. Build and push the image, and point the StatefulSet `image:` at it (the default is a placeholder).
2. Set your namespace in the `ClusterRoleBinding` `subjects[0].namespace`.
3. Fill in the three Secrets: `malachi-secrets`, `malachi-tls` and `malachi-dist-tls`. Either replace their values in
   `malachi.yaml`, or create them apart, as below. **Delete from `malachi.yaml` each Secret you create apart**, or that
   cert-manager writes: `kubectl apply` would put the placeholders of the manifest over it, and the pods would not start.

   ```sh
   # All four seed users need a non-default password, or the prod config validator refuses to boot.
   kubectl create secret generic malachi-secrets \
     --from-literal=release-cookie="$(openssl rand -hex 32)" \
     --from-literal=admin-pass="$(openssl rand -hex 16)" \
     --from-literal=producer-pass="$(openssl rand -hex 16)" \
     --from-literal=consumer-pass="$(openssl rand -hex 16)" \
     --from-literal=app-pass="$(openssl rand -hex 16)"
   ```

   The pods read them from files mounted at `/etc/malachi/secrets`, so none is in the environment of a process. The
   working copy of the cookie goes to `/tmp`, an `emptyDir` in memory. Leave `MALACHI_COOKIE_DIR` unset; on the data
   volume the next pod would refuse to start.

   A clustered node refuses to start on the placeholder cookie of the manifest, or on any cookie shorter than
   20 bytes.

   The pods also need **the certificate they serve with**, in the `malachi-tls` Secret, for the client protocol (4040)
   and the console (4041) alike. It has to name every host a client dials: the pods in the headless service, the two
   Services, and the name your operators open the console at. From a certificate of your own:

   ```sh
   kubectl create secret tls malachi-tls --cert=server.crt --key=server.key
   ```

   cert-manager can write the same Secret. The pods read it when they start, so a renewed certificate takes a
   `kubectl rollout restart statefulset/malachi`.

   The manifest also runs **inter-node distribution over mutual TLS** (`MALACHI_DIST_TLS`), which a clustered
   node requires. Provide the CA + a CA-signed node cert/key and the `ssl_dist` options file via the
   `malachi-dist-tls` Secret. The connecting pod checks that the peer's certificate names the host it dialled,
   each pod's name in the headless service, and OTP's default check takes no wildcard, so one certificate names
   the three pods (issue it again when the StatefulSet grows, or give each pod its own, from cert-manager say).
   Use a CA of its own for distribution, not the one that signs client certificates. With namespace `default`:

   ```sh
   DIST_CERT_DIR=dist DIST_CONF_PREFIX=/etc/malachi/dist \
   DIST_CERT_HOSTS=malachi-0.malachi-headless.default.svc.cluster.local,malachi-1.malachi-headless.default.svc.cluster.local,malachi-2.malachi-headless.default.svc.cluster.local \
     bash scripts/generate-dist-certs.sh
   kubectl create secret generic malachi-dist-tls \
     --from-file=ca.crt=dist/ca.crt \
     --from-file=node.crt=dist/node.crt \
     --from-file=node.key=dist/node.key \
     --from-file=dist_tls.conf=dist/dist_tls.conf
   ```

   The pods bind epmd and the distribution port to their pod IP (`MALACHI_DIST_INTERFACE`), and the
   `malachi-distribution` NetworkPolicy lets only the Malachi pods reach those two ports; it takes effect only
   with a CNI that enforces NetworkPolicy.

   The same policy keeps the HTTP port (4041) to named clients, because it carries the operator console and an API
   that changes the cluster: the `monitoring` namespace, and pods labelled `malachi-console-client: "true"`. Put
   the namespace of your own Prometheus there, and that of your ingress controller if it serves the console. Both have
   to speak HTTPS to it.

4. Apply:

   ```sh
   kubectl apply -f malachi.yaml
   kubectl rollout status statefulset/malachi
   ```

## Verify

```sh
# readiness (each pod exposes /health and /ready on 4041)
kubectl get pods -l app=malachi

# the cluster's metrics, including the failure-domain gauge
kubectl port-forward svc/malachi-console 4041:4041
# ca.crt is the CA of the malachi-tls certificate, which has to name localhost for this; or give curl --connect-to
# with an account that has a console role: the admin here, a viewer for a scraper
TOKEN=$(curl -s --cacert ca.crt -H 'Content-Type: application/json' -d '{"username":"admin","password":"<admin-pass>"}' \
  https://localhost:4041/token | jq -r .token)
curl -s --cacert ca.crt -H 'Accept: text/plain' -H "Authorization: Bearer $TOKEN" https://localhost:4041/metrics | grep malachi_domain_violations

# the console: https://localhost:4041, on the pod the port-forward picked

# drive the log protocol from the reference client against the client Service
kubectl port-forward svc/malachi 4040:4040
MALACHI_PORT=4040 MALACHI_CLIENT_TLS=true MALACHI_CLIENT_TLS_CACERT=ca.crt node ../../scripts/producer.js orders 100 --create
```

If nodes are unlabelled (no `topology.kubernetes.io/zone`), the zone is empty, placement falls back to
no-spread, and `malachi_domain_violations` reports the segments that cannot meet `min_domains`, the
degradation is surfaced, not hidden.

## Dynamic discovery (alternative)

For an autoscaling, non-fixed deployment you can swap the `epmd` strategy for Kubernetes-API discovery:

```yaml
- name: MALACHI_CLUSTER_STRATEGY
  value: kubernetes
- name: MALACHI_CLUSTER_KUBERNETES_SELECTOR
  value: app=malachi
- name: MALACHI_CLUSTER_KUBERNETES_NODE_BASENAME
  value: malachi
```

This needs a `get/list/watch` on `pods` in the RBAC, and the discovered node names must match
`RELEASE_NODE` (with a StatefulSet + headless service and `mode: hostname` they do). The `ra` peer set
still comes from `MALACHI_LOG_NODES`, since Raft membership is explicit, dynamic *membership* changes
ride on the rebalancing coordinator, not on discovery.

Since libcluster 3.5.1, Kubernetes-API discovery always verifies the API server's certificate against
the service account's CA (`/var/run/secrets/kubernetes.io/serviceaccount/ca.crt`), in every mode,
`hostname` included. The pod must therefore mount its service-account token: keep
`automountServiceAccountToken` unset or `true` on both the `malachi` ServiceAccount and the pod spec.
If the CA file is missing or invalid, every poll fails and libcluster logs an error, but polling goes on
(every 10 seconds by default) and the peers a node already had are kept. A node that never had peers
stays alone until the CA file is readable again, and then joins on the next poll, with no restart. So
when a node stays alone after switching to this strategy, check the pod logs for libcluster TLS or
request errors, and fix the mount rather than restarting the pod.
