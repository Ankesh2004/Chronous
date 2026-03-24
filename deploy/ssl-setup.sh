#!/bin/bash
# sets up free TLS certificates with let's encrypt on an AWS EC2 instance
# run this AFTER your domain DNS is pointing to the instance's elastic IP
#
# usage: ssh deploy@YOUR_EC2_IP   (or ssh -i key.pem deploy@YOUR_EC2_IP)
#        cd chronous
#        sudo bash deploy/ssl-setup.sh YOUR_DOMAIN

set -e

DOMAIN=$1

if [ -z "$DOMAIN" ]; then
    echo "usage: sudo bash deploy/ssl-setup.sh yourdomain.com"
    exit 1
fi

echo "=== setting up TLS for $DOMAIN ==="

# install certbot
apt-get update
apt-get install -y certbot

# stop nginx so certbot can bind to port 80
cd /home/deploy/chronous
docker compose -f docker-compose.prod.yaml stop nginx

# get the cert
certbot certonly --standalone -d "$DOMAIN" --non-interactive --agree-tos --email "admin@$DOMAIN"

# bring nginx back up — it'll pick up the certs from the mounted volume
docker compose -f docker-compose.prod.yaml up -d nginx

echo ""
echo "=== TLS setup done! ==="
echo ""
echo "now update deploy/nginx.conf:"
echo "  1. replace YOUR_DOMAIN with $DOMAIN"
echo "  2. uncomment the HTTPS server block"
echo "  3. uncomment the HTTP->HTTPS redirect block"
echo "  4. comment out or remove the HTTP-only server block"
echo "  5. run: docker compose -f docker-compose.prod.yaml restart nginx"
echo ""
echo "to auto-renew certs, add this cron job (sudo crontab -e):"
echo "  0 3 1 * * certbot renew --quiet && cd /home/deploy/chronous && docker compose -f docker-compose.prod.yaml restart nginx"
