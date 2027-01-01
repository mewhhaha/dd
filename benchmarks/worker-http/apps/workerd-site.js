// Runs one app as an ordinary configured worker with one storage object.
export { App } from "./workerd-shim.js";

export default {
  fetch(request, env) { return env.APP.getByName("site").fetch(request); },
};
