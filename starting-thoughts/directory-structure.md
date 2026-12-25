aankh/
├── Cargo.toml                  # Workspace manifest + shared lints & dependencies
├── AGENTS.md                   # Coding agent boundaries & Definition of Done
├── slack-manifest.json         # Importable Slack Socket Mode manifest
├── assets/                     # SVG/PNG logos & favicons
├── crates/
│   ├── aankh-protocol/         # Pure DTOs (WASM + native safe): WireMsg, NodeTelemetry, HitlPrompt
│   ├── aankh-core/             # Control plane engine: SQLite (sqlx), DAG scheduler, model router
│   ├── aankh-slack/            # Socket Mode WS loop, Block Kit HITL cards, thread mapper
│   ├── aankhd/                 # Headless worker binary (GPU/UMA metrics + sandbox runner)
│   ├── aankh-ui/               # Dioxus 0.7 WASM frontend (renders inside Tauri webview, uses tokens.css)
│   └── aankh-desktop/          # Tauri v2 native host: tray icon, IPC commands, embeds aankh-core
│       ├── Cargo.toml
│       ├── build.rs            # Calls tauri_build::build()
│       ├── tauri.conf.json     # Points beforeBuildCommand -> dx build, frontendDist -> ../aankh-ui/dist
│       └── icons/              # Generated app & tray icons (from your aankh favicon/logo)
└── tests/                      # Cross-crate integration & contract tests
