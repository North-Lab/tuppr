# North-Lab fork of tuppr

This fork is upstream [`home-operations/tuppr`](https://github.com/home-operations/tuppr)
0.5.18 plus [#681](https://github.com/home-operations/tuppr/pull/681), which
adds `spec.hooks.preBatch`: hook Jobs that must succeed before each batch of
nodes is cordoned. We need it to move a CloudNativePG primary off a node before
tuppr upgrades that node.

The work is on the branch `alpha/pre-batch-hooks`. `main` follows upstream.

## What differs from upstream

Cherry-picked from #681, oldest first (hashes are the PR's):

| Commit     | Change                                                          | Why                                                                                                  |
| ---------- | --------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------- |
| `4836ba80` | Gate every batch on pre-batch hooks                             | The feature itself                                                                                   |
| `9273d8a1` | Close pre-batch hook gaps found in review                       | A running hook keeps other plans from starting, and hooks don't run again once a batch has disrupted a node |
| `a9234198` | Fail an expired pre-batch hook ahead of the batch gates         | A closed maintenance window or an unreachable node no longer delays the failure                      |
| `a8446e64` | Date a hook result from its Job's completion time               | A result that is seen late doesn't count as fresh                                                    |
| `2a21564d` | Count a hook's retry timeout from its Job's failure time        | A failure that is seen late doesn't get a new retry budget                                           |

Our own:

- **`fix(talosupgrade): clear pre-batch hook state on a reset`**: 0.5.18 moved
  the reset's status write, so #681 no longer cleared its state there. A run that
  was reset after a failed hook failed again at once.
- **`fix(talosupgrade): never start a batch on an outdated hook result`**: a hook's
  success counts only while the run goes straight on to its batch. With #681 alone,
  a run held up for less than 5 minutes, or one retrying a node whose upgrade Job
  was lost, could start on a result that was no longer true. A resumed run also
  waits its turn before its hooks go on (0.5.18's #879).
- **`fix(talosupgrade): don't retry an upgrade Job behind the pre-batch hooks`**: the
  Job could start its pod three times, each draining the node, with only the first
  covered by the hooks. With pre-batch hooks it gets one attempt, and a failure
  stops the run. Plans without them keep three.
- **`test(e2e)`**: the 3-control-plane leg checks on real Talos nodes that a failing
  hook keeps its node uncordoned, and that a passing one runs once per node.
- **Publishing**: the release workflow lowercases the owner in the chart's
  registry path (`North-Lab` is not a valid one), and a prerelease doesn't move
  the `rolling` tag. The chart's default image and its docs point at
  `ghcr.io/north-lab`.
- **`hooks/cnpg/Dockerfile` and `cnpg-hook-image.yaml`**: the image for our hook
  Job, with bash, `kubectl` and `kubectl-cnpg`. The hook script is not in it; the
  cluster's repo mounts it from a ConfigMap.

The Go module path is still upstream's, which keeps rebases and cherry-picks small.

## Cut an alpha

Use the next patch version after the upstream base, so that upstream's own
release sorts above it: 0.5.18 gives `0.5.19-alpha.1`, then `0.5.19-alpha.2`.
Tags have no `v`.

1. Push `alpha/pre-batch-hooks`.
2. Publish a prerelease. Keep `--prerelease`, or the `rolling` tag moves, and keep
   `-R`, because `gh` can pick upstream in a fork:

   ```sh
   gh release create 0.5.19-alpha.1 -R North-Lab/tuppr \
     --target alpha/pre-batch-hooks --prerelease \
     --title 0.5.19-alpha.1 --notes "0.5.18 with home-operations/tuppr#681"
   ```

The Release workflow then publishes, for amd64 and arm64:

- `ghcr.io/north-lab/tuppr:0.5.19-alpha.1`
- `oci://ghcr.io/north-lab/charts/tuppr:0.5.19-alpha.1`, with the image's digest
  pinned

It sets the chart's version from the tag, so don't edit `Chart.yaml`.

### Hook image

A push to `alpha/**` that changes `hooks/cnpg/` builds and publishes it. The tag is
the Dockerfile's `CNPG_VERSION` without the `v`, so a rebuild with the same
version overwrites it.

After the first publish of each package, check that it is public in its settings
on GitHub; otherwise the cluster needs a pull secret.

## Update to a new upstream release

For example, from 0.5.18 to 0.5.20:

1. Check whether the release has #681. If so, [drop the fork](#drop-the-fork).
2. Rebase our commits onto the new tag:

   ```sh
   git fetch upstream --tags
   git switch alpha/pre-batch-hooks
   git rebase --onto 0.5.20 0.5.18
   ```

3. Check whether #681 changed since the commits above. If so, replace our
   cherry-picks with its new commits, using `git cherry-pick -x`:

   ```sh
   git fetch upstream pull/681/head
   git log --oneline 2a21564d..FETCH_HEAD
   ```

4. Check that a reset still clears `status.preBatchHooks`, since upstream may move
   that code again.
5. Regenerate and test:

   ```sh
   mise run generate
   mise run helm-crds
   mise run helm-docs
   mise run test
   mise run test-integration
   mise run helm-test
   ```

6. Update the versions and commits in this file, push with
   `git push --force-with-lease`, and cut `0.5.21-alpha.1`. Older alphas keep
   their tags.

## Drop the fork

Drop it once an upstream release includes #681:

1. Check that the release also has our three fixes above: it clears the hook state on
   a reset, never starts a batch on an outdated hook result, and doesn't retry an
   upgrade Job without the hooks.
   If one is missing, send it upstream first and stay on the fork.
2. Compare the released `spec.hooks.preBatch` with ours, since review may have
   changed its fields, and update the cluster's `TalosUpgrade` to match.
3. Point the cluster back at `oci://ghcr.io/home-operations/charts/tuppr` and
   remove any override of the image repository.
4. Move `hooks/cnpg` and its workflow to another repo before archiving this one.
   The hook still needs that image.
