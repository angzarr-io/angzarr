# Deploying angzarr

The images, the charts and the test cluster are told of in the
[README of the repository](../README.md#images-chart-and-test-cluster).

## What an operator calls

Each component's coordinator answers an operator on port 50052 of its pod, by gRPC. No Service
leads there, and nobody is asked who he is: whoever reaches the port may call all of it.

You need `kubectl`, [`grpcurl`](https://github.com/fullstorydev/grpcurl) and angzarr's protos,
since the coordinator does not say by itself what it serves. The examples are of the component
`projector-stock-reservations` in the namespace `shop`; put yours in their place. An alert's
`live_shop/projector-x` is the deployment `projector-x` in the namespace `live`, of the Helm
release `shop`.

Once, the protos that your coordinator is built with. In a checkout of this repository, go to
the release that is installed, not `main`. The deployment says which it is, and its tag has a
`v` before it:

```bash
chart=$(kubectl --namespace shop get deployment projector-stock-reservations \
    --output 'jsonpath={.metadata.labels.helm\.sh/chart}')
git checkout "v${chart#angzarr-}"
git clone https://github.com/angzarr-io/angzarr-project target/angzarr-project
git -C target/angzarr-project checkout "$(sed -n 's/^angzarr-project = .*rev = "\([^"]*\)".*/\1/p' Cargo.toml)"
```

**An application on one machine** takes the same calls on the port that it is given by
[`ANGZARR_MANAGEMENT_LISTEN`](../docs/embedded/configuration.md#ports), such as
`127.0.0.1:50052`. It needs no `kubectl`. For the protos, go to the commit that you installed
`angzarr-app` from in place of the release, run the last two lines above, and leave out the next step.

In a terminal of its own, which stays open. It ends with the pod: begin it again after a release.

```bash
kubectl --namespace shop port-forward deployment/projector-stock-reservations 50052
```

In another, once:

```bash
call() {
    grpcurl -plaintext -import-path target/angzarr-project/proto \
        -proto io/angzarr/transport/distributed/v1/dead_letter_queue.proto \
        -proto io/angzarr/transport/distributed/v1/readiness_admin.proto \
        -proto io/angzarr/transport/distributed/v1/suspension_admin.proto \
        -d "$2" localhost:50052 "io.angzarr.transport.distributed.v1.$1"
}
```

**How a component stands.** One that is well has no `conditions`. A suspended one has
`READINESS_CONDITION_SUSPENDED`, and under `suspensions` since when.

```bash
call ReadinessAdminService/GetComponentReadiness '{"component": "projector-stock-reservations"}'
```

**List its dead letters**: each with its `id`, its `handler`, and why it failed. A page has 100 at
most; is there a `nextPageToken`, ask again with it as `page_token`.

```bash
call DeadLetterQueueService/ListDeadLetters '{"handler": "projector-stock-reservations"}'
```

**Put one back**, by its id, once its cause is mended; or all of a component. Those under `putBack`
have left the list, and their events are tried as any other. The answer does not wait for that: list
again a little later, and one that failed for good again is there as a new dead letter; one that
makes your code crash is so only after its 16 crashes, about half an hour. Under
`notPutBack` is why others stay: their component is suspended (resume it first), or runs nowhere.

```bash
call DeadLetterQueueService/ReplayDeadLetters '{"id": 111}'
call DeadLetterQueueService/ReplayDeadLetters '{"handler": "projector-stock-reservations"}'
```

**A RabbitMQ queue that an older release made** may have other properties than this one
asks for, such as the delay before an event comes again. RabbitMQ changes no queue that is there. Then the handler gets no
events, and its log says that the queue could not be made, with RabbitMQ's own text,
`PRECONDITION_FAILED`. The queue is called `<bus name>.<handler>`, the bus name being
`<namespace>_<release>` unless `ANGZARR_EVENT_BUS_NAME` says otherwise. Stop the handler, remove
the queue by `rabbitmqctl delete_queue`, and start it: it makes the queue anew. **Removing it
drops what waited in it.** Nothing is lost from the store: each stream's events come with its
next one, or when you have the handler backfilled.

**Resume a suspended component**, once the cause is mended. The answer is `{}`; one that is not
suspended is answered `ANGZARR_REASON_SUSPENSION_NOT_FOUND`. Its dead letters stay: put them back after it.

```bash
call SuspensionAdminService/ResumeSuspension '{"component": "projector-stock-reservations"}'
```
