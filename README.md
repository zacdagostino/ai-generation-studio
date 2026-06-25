# ai-generation-studio
Desktop studio for multi-provider AI content generation, workflow management, activity tracking, prompt/image tooling, and batch export operations.

## Shared key file

This app stores saved keys in an encrypted repo file named `shared-keys.enc.json`.

1. Launch the app.
2. Enter the unlock code when prompted.
3. Save or update your keys in the app.
4. Commit and push `shared-keys.enc.json`.
5. On another PC, pull the repo, launch the app, enter the same code, and the keys will load.

Notes:

- The unlock code is currently hardcoded in the app.
- This syncs saved keys and posting credentials, not every local cache or project artifact under Electron `userData`.
