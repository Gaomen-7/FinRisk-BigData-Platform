# FinRisk T1 fin-web image (NO `# syntax=` directive)
FROM nginx:1.27-alpine

ENV TZ=Asia/Shanghai

COPY nginx.conf /etc/nginx/conf.d/default.conf
COPY html /usr/share/nginx/html

EXPOSE 80

HEALTHCHECK --interval=15s --timeout=5s --start-period=10s --retries=5 \
  CMD wget -q -O - http://127.0.0.1/healthz | grep -q ok || exit 1

CMD ["nginx", "-g", "daemon off;"]