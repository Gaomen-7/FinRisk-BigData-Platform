# FinRisk T7 fin-web multi-stage image (NO `# syntax=` directive)
# Stage 1: Node 22 builds the Vue3 + Vite bundle.
# Stage 2: Nginx serves static dist/ only; no Node runtime exists in the final image.
FROM node:22-alpine AS build

ENV TZ=Asia/Shanghai
WORKDIR /app

COPY package.json package-lock.json .npmrc ./
RUN npm ci --no-audit --no-fund

COPY index.html vite.config.js ./
COPY src ./src
RUN npm run build

FROM nginx:1.27-alpine AS runtime

ENV TZ=Asia/Shanghai

COPY nginx.conf /etc/nginx/conf.d/default.conf
COPY --from=build /app/dist /usr/share/nginx/html

EXPOSE 80

HEALTHCHECK --interval=15s --timeout=5s --start-period=10s --retries=5 \
  CMD wget -q -O - http://127.0.0.1/healthz | grep -q ok || exit 1

CMD ["nginx", "-g", "daemon off;"]