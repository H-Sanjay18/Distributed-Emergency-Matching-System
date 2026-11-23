FROM nginx:1.27-alpine

COPY ui/15-ui-env.envsh /docker-entrypoint.d/15-ui-env.envsh
RUN chmod +x /docker-entrypoint.d/15-ui-env.envsh

COPY ui/nginx.conf.template /etc/nginx/templates/default.conf.template
COPY ui/public/ /usr/share/nginx/html/

EXPOSE 80
