# 本机和 CI 用的 Postgres：官方镜像加 pgvector 和 PostGIS（设计文档 6b 检索的 5.1、ADR-0047）。
# 官方镜像不带这两个扩展；它里面已经配好了 PGDG 的 apt 源，直接装对应大版本的包。
#
# 版本写死，登记在 docs/infra/versions.md。PGDG 的源只留最新的包：上游出了新版本之后这里会
# 构建失败（找不到这个版本），那时改这里的版本号并更新 versions.md，不要去掉版本号。
FROM postgres:19.0

RUN apt-get update \
 && apt-get install -y --no-install-recommends \
      "postgresql-19-pgvector=0.8.7-*" \
      "postgresql-19-postgis-3=3.7.0+*" \
 && rm -rf /var/lib/apt/lists/*
