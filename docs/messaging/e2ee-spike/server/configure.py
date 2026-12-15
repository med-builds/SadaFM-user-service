from pathlib import Path
from secrets import token_urlsafe
import yaml

root = Path(__file__).resolve().parent
path = root / "homeserver.yaml"
config = yaml.safe_load(path.read_text())
config.update(
  server_name="sadafm.test",
  listeners=[{"port":18081,"bind_addresses":["127.0.0.1"],"type":"http","tls":False,
              "resources":[{"names":["client"],"compress":False}]}],
  report_stats=False,
  enable_registration=False,
  allow_guest_access=False,
  enable_metrics=False,
  federation_domain_whitelist=[],
  trusted_key_servers=[],
  registration_shared_secret=token_urlsafe(32),
  suppress_key_server_warning=True,
  modules=[{"module":"policy.ChatPolicy","config":{"fixture":str(root/"policy.json")}}]
)
path.write_text(yaml.safe_dump(config))
(root/"policy.json").write_text("{}\n")
