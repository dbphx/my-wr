# Runs the Worker on workerd alone, without wrangler's development proxies.
# Used by scripts/compare.sh, which fills in the key.
using Workerd = import "/workerd/workerd.capnp";
const config :Workerd.Config = (
  services = [
    (name = "main", worker = .main),
    (name = "internet", network = (allow = ["public", "private"])),
  ],
  sockets = [(name = "http", address = "127.0.0.1:8789", http = (), service = "main")],
);
const main :Workerd.Worker = (
  modules = [(name = "index.js", esModule = embed "src/index.js")],
  compatibilityDate = "2026-12-01",
  durableObjectNamespaces = [(className = "CursorHolder", uniqueKey = "cursor-holder")],
  durableObjectStorage = (inMemory = void),
  bindings = [
    (name = "CURSOR", durableObjectNamespace = "CursorHolder"),
    (name = "ORIGIN", text = "http://127.0.0.1:8088"),
    (name = "TICKET_PUBLIC_KEY", fromEnvironment = "TICKET_PUBLIC_KEY"),
  ],
);
