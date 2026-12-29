# A member hangs

A member stops making progress without dying. Its peers may report `unhealthy` while it still reports
`healthy`. Nothing proves it is gone, so it cannot be removed; the recovery is a retry of the same members.

- **IRO sees:** some members report `unhealthy` while the stuck member still reports `healthy`
- **IRO does:** sends `pause` to the healthy participants of a same-members retry, then waits up to
  `--vllm-pause-timeout` for every participant to report `unhealthy`
- **Ends with:** the same members serving when every participant reports `unhealthy` within the timeout and
  `retry` succeeds. If the stuck member never reports `unhealthy`, as when its engine is blocked in an in-flight
  collective that `pause` does not interrupt, the wait times out, the reconfig fails, and the controller resets
  the group with reason `reconfig_failed`
- **Rules:** [a reconfig that changes no members cannot repeat within 2 minutes
  (C6)](../components/controller.md#safety-checks), [reconfigs](../components/controller.md#repairing-a-fault),
  [vLLM driver](../components/engines/vllm.md#driver)

[example member-hangs]: ../scenarios/member-hangs.json
