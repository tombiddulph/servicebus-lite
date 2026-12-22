# Source visibility checklist

Keep the development repository private. Obtain explicit owner approval for
the exact commit and destination before any public transfer. Source visibility
does not authorise a package, container, tag or GitHub release.

## Before transfer

- [x] The README links to the [Apache-2.0 licence](../LICENSE).
- [ ] Review [third-party notices](../THIRD-PARTY-NOTICES.md) and historical
  content for the final candidate.
- [ ] Freeze the candidate SHA. Verify all reachable signatures locally and
  on GitHub, check author and committer identities, and inspect messages,
  trailers and historical files for personal data and internal infrastructure.
  Review even deleted files. Resolve or explicitly accept residual disclosures.
- [ ] Create a private, single-branch copy from the reviewed tip. Check
  `git fsck --full`, `git show-ref` and `git rev-list --count main`.
  Scan the copy with `gitleaks git --log-opts=main --redact`; review every
  finding privately. Rotate exposed secrets before any transfer.
- [ ] Rehearse the README from a fresh checkout, verify local links and
  confirm all five Test jobs pass on the candidate. Recheck after changes.
- [ ] Agree the final repository name and verify package, image and documentation
  URLs. Keep approval records in the private release record outside version
  control and supply their exact trusted URLs through the explicit
  approval-record configuration in the
  [release tool](../tools/release/private_rehearsal.py) after any migration.

## Destination controls

- [ ] Use an empty independent repository, initially private. Transfer only
  the reviewed `main` branch. Never mirror, fork or change visibility on the
  development repository: old pull requests and run logs can retain private
  information. Do not transfer old issues, caches, artifacts or runner access.
- [ ] Verify the destination SHA and signatures. Use GitHub-hosted runners,
  read-only workflow tokens, no inherited secrets and approval for external
  fork workflows. Enable Dependabot alerts and review outstanding findings.
- [ ] Require signed commits, passing Test jobs and pull requests on `main`;
  prevent deletion and force pushes. If the plan requires public visibility
  for controls, have the owner approve that interval and apply them immediately
  at cutover. Verify private vulnerability reporting, secret scanning and
  push protection as soon as available. Test the [reporting path](../SECURITY.md)
  before inviting contributions.

Keep [artifact release gates](release-policy.md) separate. Repeat this review
if the candidate or destination changes.
