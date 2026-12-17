# Vite React Router Example

This workspace example uses React Router framework mode through
`@react-router/dev/vite`, then runs the worker inside the local `dd` runtime
during Vite development via
`@mewhhaha/vite-plugin-dd/react-router`. The dd plugin uses Vite's
module-runner transforms in dev, so there is no extra React Router server-build
shim in the example config. Vite still serves its own module graph, client
runtime, and React Router development endpoints.

The worker binds `EXAMPLE_MEMORY` and passes it through React Router's request
context. The project route loader increments a transactional request counter with
`memory.atomic(...)`, renders the count, and app responses mirror it in
`x-memory-count`. The smoke test requires both values to advance together.

Tailwind CSS is enabled through `@tailwindcss/vite`; the root route imports
`app/tailwind.css` and uses a Tailwind component class in the navigation.

```bash
pnpm --filter dd-vite-react-router-example dev
pnpm --filter dd-vite-react-router-example build
pnpm --filter dd-vite-react-router-example smoke
```

The generated production deployment config points at the bundled dd worker entry and the React Router client asset directory:

```text
dist/vite-react-router/worker.js
dist/vite-react-router/dd.deploy.json
dist/react-router/client/
dist/dd.workers.json
```

### Compile the worker with Scriptw

Run these commands from the repository root with a local dd server running.

```sh
pnpm --filter dd-vite-react-router-example build:scriptw
./out/dd deploy-config examples/vite-react-router/dist/vite-react-router/dd.deploy.json
```

The generated config sends the worker and its private `server-modules/` chunks
to Scriptw at deployment. Browser assets stay in the client directory. Run
`pnpm --filter dd-vite-react-router-example build` to return to the default JavaScript VM.
