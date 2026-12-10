"""Adaptateurs du mode live : client commun, plugin pytest, listener Robot Framework.

Le live ne doit jamais gêner les tests : toute erreur est interceptée et signalée par un
avertissement, le client se désactive et la pipeline dépose quand même le rapport final.
"""

from test_analytics_cli.live.client import LiveClient, from_env

__all__ = ["LiveClient", "from_env"]
