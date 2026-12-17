# syntax=docker/dockerfile:1.7
#
# Dashboard image: static assets served by unprivileged nginx, which also acts
# as the dashboard's mTLS gateway to the cluster (see nginx.conf).
ARG NODE_IMAGE=node:22-alpine@sha256:83d923b3c7447fd998cbada9d918d67f64efc7375a104f4ce681f0e8cd496400
ARG NGINX_IMAGE=nginxinc/nginx-unprivileged:1.29-alpine@sha256:0c79d56aee561a1d81c63f00eee5fb5fe29279560cdc55e91425133104c7fbe6

FROM ${NODE_IMAGE} AS build
WORKDIR /web
COPY package.json package-lock.json ./
RUN --mount=type=cache,target=/root/.npm npm ci --no-audit --no-fund
COPY . .
RUN npm run build

FROM ${NGINX_IMAGE}
COPY --from=build /web/dist /usr/share/nginx/html
COPY nginx.conf /etc/nginx/nginx.conf
COPY --chmod=0755 docker-entrypoint.sh /usr/local/bin/aegis-dashboard-entrypoint
USER 65532:65532
EXPOSE 8080
ENTRYPOINT ["/usr/local/bin/aegis-dashboard-entrypoint"]
