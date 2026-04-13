"""
Configuration pytest — ajoute le repertoire racine au sys.path
pour permettre les imports cross-packages (plugins, dags, tests).
"""

import sys
import os

# Ajoute la racine du projet (parent de tests/) pour que 'plugins' soit importable
sys.path.insert(0, os.path.dirname(os.path.dirname(__file__)))
