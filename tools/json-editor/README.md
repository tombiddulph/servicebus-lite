# Explorer JSON editor

The broker ships the checked-in CodeMirror 6 bundle. Building or running the
broker needs no Node installation or network access for the editor. To rebuild
after changing `editor.js` or updating dependencies, run these commands here
with Node 24 and npm:

```sh
npm ci --ignore-scripts
npm run build
```

Commit the lockfile and generated `src/ServiceBusLite.Explorer/wwwroot/json-editor.js`.
Review dependency changes and the embedded MIT notices before distribution.
