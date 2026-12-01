FROM nginx:1.27-alpine

COPY nginx.conf /etc/nginx/nginx.conf

# Ajustar permisos para ejecutar como usuario sin privilegios (UID 101 nginx)
RUN chown -R nginx:nginx /etc/nginx /var/cache/nginx /var/log/nginx

USER 101

EXPOSE 8080

CMD ["nginx", "-g", "daemon off;"]
