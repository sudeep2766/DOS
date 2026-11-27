One thing

before ./run do ts
install requirements
sudo mariadb < schema.sql
run main and seed
then ./run

while testing k6, update the ip



Prometheus ad other telemetry shi
sudo apt install -y prometheus prometheus-node-exporter prometheus-mysqld-exporter

Create /etc/mysqld-exporter.cnf:
[client]
user=exporter
password=ExpPass123
host=127.0.0.1

sudo systemctl restart prometheus-mysqld-exporter




install grafana(debian):
sudo apt install -y apt-transport-https gpg wget
sudo mkdir -p /etc/apt/keyrings
wget -q -O - https://apt.grafana.com/gpg.key | gpg --dearmor | sudo tee /etc/apt/keyrings/grafana.gpg >/dev/null
echo "deb [signed-by=/etc/apt/keyrings/grafana.gpg] https://apt.grafana.com stable main" | sudo tee /etc/apt/sources.list.d/grafana.list
sudo apt update && sudo apt install -y grafana
sudo systemctl enable --now grafana-server


lot of set up left





