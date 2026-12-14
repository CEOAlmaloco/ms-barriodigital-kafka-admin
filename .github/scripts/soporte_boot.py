"""Avisa cuando la versión de Spring Boot del pom pierde soporte (fuente: endoflife.date)."""
import datetime
import json
import re
import sys
import urllib.request

AVISO_DIAS = 60

with open("pom.xml", encoding="utf-8") as f:
    pom = f.read()
match = re.search(r"<parent>.*?spring-boot-starter-parent.*?<version>(\d+)\.(\d+)\.[^<]*</version>", pom, re.S)
if not match:
    print("::error::No se encontró la versión de spring-boot-starter-parent en pom.xml")
    sys.exit(1)
cycle = f"{match.group(1)}.{match.group(2)}"

with urllib.request.urlopen("https://endoflife.date/api/spring-boot.json", timeout=30) as response:
    cycles = {item["cycle"]: item for item in json.load(response)}
if cycle not in cycles:
    print(f"::error::Spring Boot {cycle} no figura en endoflife.date")
    sys.exit(1)

eol = cycles[cycle]["eol"]
if eol is False:
    print(f"Spring Boot {cycle}: sin fecha de fin de soporte.")
    sys.exit(0)

days = (datetime.date.fromisoformat(eol) - datetime.date.today()).days
if days < 0:
    print(f"::error::Spring Boot {cycle} perdió el soporte el {eol}. Hay que subir de versión.")
    sys.exit(1)
if days <= AVISO_DIAS:
    print(f"::error::Spring Boot {cycle} pierde el soporte el {eol} (en {days} días). Hay que planificar la subida.")
    sys.exit(1)
print(f"Spring Boot {cycle} con soporte hasta {eol} ({days} días).")