# Bundled Router Example

This example shows a TypeScript worker bundled with `pnpm` + `tsdown`.

## Build

```bash
cd examples/bundled-router
pnpm install
pnpm run build
```

## Deploy

```bash
./out/dd deploy bundled-router examples/bundled-router/dist/worker.js
```

## Invoke

```bash
./out/dd invoke bundled-router --method GET --path /
./out/dd invoke bundled-router --method GET --path /health
printf "hello" | ./out/dd invoke bundled-router --method POST --path /echo --header "content-type: text/plain" --body-file -
```
