import subprocess
import time

try:
    while True:

        print("\nColetando chamados do Jira...", flush=True)

        subprocess.run([
            "python3", "-u", "-c",
            "from collectors.jira_collector import coletar; coletar()"
        ], check=True)

        print("\nAtualizando Silver...", flush=True)

        subprocess.run([
            "python3", "-u", "-c",
            "from etl.jira.bronze_to_silver import transformar; transformar()"
        ], check=True)

        print("\nAtualizando Gold...", flush=True)

        subprocess.run([
            "python3", "-u", "-c",
            "from etl.jira.silver_to_gold import transformar; transformar()"
        ], check=True)

        print("\nPipeline atualizada!", flush=True)

        time.sleep(30)

except KeyboardInterrupt:
    print("\nPipeline encerrada!")