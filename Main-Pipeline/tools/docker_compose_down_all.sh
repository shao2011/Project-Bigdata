
cd /home4/haons/Prj-BigDataIntegrProc/Main-Pipeline/tools/clean-txn
docker compose down

# cd /home4/haons/Prj-BigDataIntegrProc/Main-Pipeline/tools/enrich-txn
# docker compose down
cd /home4/haons/Prj-BigDataIntegrProc/Main-Pipeline/tools/enrich-txn-new
docker compose down

# cd /home4/haons/Prj-BigDataIntegrProc/Main-Pipeline/tools/concat-enrich-feats
# docker compose down
cd /home4/haons/Prj-BigDataIntegrProc/Main-Pipeline/tools/concat-enrich-feats
docker compose -f docker-compose.redis.yml down --remove-orphans

cd /home4/haons/Prj-BigDataIntegrProc/Main-Pipeline/tools/fraud-detection-model
docker compose down

cd /home4/haons/Prj-BigDataIntegrProc/Main-Pipeline/tools/kafka-brokers
docker compose down

# cd /home4/haons/Prj-BigDataIntegrProc/Main-Pipeline/tools/clickhouse
# docker compose down

# cd /home4/haons/Prj-BigDataIntegrProc/Main-Pipeline/tools/superset
# docker compose down

# cd /home4/haons/Prj-BigDataIntegrProc/Main-Pipeline/tools/db_tele_consumers
# docker compose down

# cd /home4/haons/Prj-BigDataIntegrProc/Main-Pipeline/tools/kafka-brokers
# docker compose down

cd /home4/haons/Prj-BigDataIntegrProc/Main-Pipeline/tools
