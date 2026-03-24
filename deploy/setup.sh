#!/bin/bash
# first-time setup script for a fresh AWS EC2 ubuntu instance
# run this once after launching the instance
#
# usage: GITHUB_REPO=https://github.com/YOUR_USERNAME/chronous.git \
#        ssh -i your-key.pem ubuntu@YOUR_EC2_IP 'bash -s' < deploy/setup.sh
#
# set GITHUB_REPO before running — never hardcode tokens in this file
#
# NOTE: on AWS ubuntu AMIs, the default user is "ubuntu" not "root"

GITHUB_REPO="${GITHUB_REPO:-https://github.com/YOUR_USERNAME/chronous.git}"
REPO_DIR="chronous"

set -e

echo "=== chronous EC2 setup ==="

# update system packages
echo "[1/7] updating system..."
sudo apt-get update && sudo apt-get upgrade -y

# install docker using the official script
echo "[2/7] installing docker..."
curl -fsSL https://get.docker.com | sudo sh

# add the default ubuntu user to the docker group
# so we don't need sudo for docker commands
echo "[3/7] configuring docker permissions..."
sudo usermod -aG docker ubuntu

# create a deploy user as well (optional, but cleaner for CI/CD)
echo "[4/7] creating deploy user..."
if ! id "deploy" &>/dev/null; then
    sudo useradd -m -s /bin/bash -G docker deploy
else
    echo "user 'deploy' already exists, skipping creation..."
fi
sudo mkdir -p /home/deploy/.ssh
sudo cp ~/.ssh/authorized_keys /home/deploy/.ssh/authorized_keys
sudo chown -R deploy:deploy /home/deploy/.ssh
sudo chmod 700 /home/deploy/.ssh
sudo chmod 600 /home/deploy/.ssh/authorized_keys

# AWS security groups handle the firewall, but ufw is a nice second layer
echo "[5/7] setting up firewall (ufw)..."
sudo ufw allow OpenSSH
sudo ufw allow 80/tcp
sudo ufw allow 443/tcp
sudo ufw --force enable

# swap is critical — kafka will OOM without it on t3a.small (2GB)
# AWS EC2 instances don't come with swap by default
echo "[6/7] setting up 2GB swap..."
if [ ! -f /swapfile ]; then
    sudo fallocate -l 2G /swapfile
    sudo chmod 600 /swapfile
    sudo mkswap /swapfile
    sudo swapon /swapfile
    echo '/swapfile none swap sw 0 0' | sudo tee -a /etc/fstab
    # only swap when actually needed, not aggressively
    sudo sysctl vm.swappiness=10
    echo 'vm.swappiness=10' | sudo tee -a /etc/sysctl.conf
fi

# clone the repo
echo "[7/7] cloning repo..."
if [ ! -d "/home/deploy/$REPO_DIR" ]; then
    sudo su - deploy -c "git clone $GITHUB_REPO $REPO_DIR"
else
    echo "repo already exists, pulling updates..."
    sudo su - deploy -c "cd $REPO_DIR && git pull"
fi

# create a default .env from the example if one doesn't exist yet
echo "[8/9] configuring environment variables..."
sudo su - deploy -c "cd $REPO_DIR && if [ ! -f .env ]; then cp .env.example .env; fi"

# automatically deploy the stack
echo "[9/9] deploying the stack..."
sudo su - deploy -c "cd $REPO_DIR && COMPOSE_PARALLEL_LIMIT=1 docker compose -f docker-compose.prod.yaml --env-file .env build"
sudo su - deploy -c "cd $REPO_DIR && docker compose -f docker-compose.prod.yaml --env-file .env up -d"

PUBLIC_IP=$(curl -s http://169.254.169.254/latest/meta-data/public-ipv4 2>/dev/null || echo "13.206.44.175")

echo ""
echo "=== setup & deployment complete! ==="
echo ""
echo "the application and full observational stack (LGTP) is now running."
echo "next steps:"
echo "  1. view UI dashboards at: http://$PUBLIC_IP/grafana (if nginx is active) or http://$PUBLIC_IP:3000"
echo "  2. ssh deploy@$PUBLIC_IP  (or ssh -i your-key.pem deploy@$PUBLIC_IP) to access the server interactively"
echo "  3. check docker logs: cd test-chronous && docker compose -f docker-compose.prod.yaml logs -f"
echo "don't forget to:"
echo "  - replace YOUR_USERNAME in this script with your actual github username"
echo "  - set up github secrets for CI/CD (EC2_HOST, EC2_USER, EC2_SSH_KEY)"
echo "  - make sure your EC2 security group has ports 22, 80, 443 open"
