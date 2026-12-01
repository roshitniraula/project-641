# Git & Pull Request Workflow Rule

- **Never push directly to `main`**: All modifications must be made on a dedicated branch (following the `<area>/<short-description>` pattern, e.g. `dashboard/...`; Phase 2 tasks use `Phase2<Name><Task>`, branched from `17NovPhase2Reqs`, per `Assignments/phase-02/README.md`).
- **Always open a Pull Request**: Whenever changes are completed or requested, commit them to the feature branch, push the branch to the remote repository, and open a Pull Request against `main`.
- **Review before merge**: No changes may be merged into `main` without explicit code review and PR approval. Roshit reviews teammates' PRs; any one teammate approves Roshit's.
