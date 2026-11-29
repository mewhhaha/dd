return (() => {
  const { Error } = __bootstrap.primordials;
  class AssertionError extends Error {
    constructor(message) {
      super(message);
      this.name = "AssertionError";
    }
  }
  function assert(value, message = "Assertion failed.") {
    if (!value) throw new AssertionError(message);
  }
  return { AssertionError, assert };
})();
