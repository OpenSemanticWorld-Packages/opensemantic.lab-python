"""Start the generic OPC UA client app. Settings come from OSL_CLIENT_* variables."""

import logging

from opensemantic.lab import ClientAppConfig, config_from_env, main

logging.basicConfig(level=logging.INFO)
# asyncua logs every notification at INFO.
logging.getLogger("asyncua").setLevel(logging.WARNING)

main(config_from_env(ClientAppConfig()))
