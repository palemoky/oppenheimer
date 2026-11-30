-- +goose Up

-- 检索的库（设计文档 6b 检索 5.2 节，ADR-0047）。一行文档是“某一类（kind）内容的一篇”，一行分块是它的一节。
CREATE EXTENSION IF NOT EXISTS vector;

CREATE TABLE documents (
    id           bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    kind         text        NOT NULL,               -- runbook、postmortem
    source       text        NOT NULL,               -- 仓库里的相对路径
    title        text        NOT NULL,
    meta         jsonb       NOT NULL DEFAULT '{}',  -- 覆盖的告警、实验编号
    -- 整篇的哈希，含向量模型名：入库时没变就整篇跳过，换模型等于内容变了。
    content_hash bytea       NOT NULL,
    updated_at   timestamptz NOT NULL DEFAULT now(),
    UNIQUE (kind, source)
);

CREATE TABLE chunks (
    id           bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    document_id  bigint NOT NULL REFERENCES documents (id) ON DELETE CASCADE,
    ord          int    NOT NULL,                    -- 在文档里的第几块
    heading      text   NOT NULL,                    -- 属于哪一节
    -- 拼在正文前面建索引的几行（文档标题、覆盖的告警），设计 5.2 节的表里没有这一列。存下来是为了
    -- 库里的内容能原样还原成建索引用的文字：进程内的 BM25 从库里取语料时，和这两路索引的是同一段文字。
    context      text   NOT NULL DEFAULT '',
    body         text   NOT NULL,                    -- 原文，返回给调用方的就是它
    -- 应用分好词之后写进来的（tokenize 包）。Postgres 自带的分词不会切中文，见设计 6.1 节。
    tokens       tsvector NOT NULL,
    -- 可以为空：只做关键词检索时不需要向量。不建索引：不建时逐行算距离，结果是精确的。
    embedding    vector(1024),
    embed_model  text,                               -- 模型名加摘要（bge-m3@de994c00338d）
    -- 这一块建索引用的文字加模型名的哈希。文档变了时，哈希没变的块沿用原来的向量。
    content_hash bytea  NOT NULL,
    UNIQUE (document_id, ord)
);

CREATE INDEX chunks_tokens_gin ON chunks USING gin (tokens);

-- +goose Down
DROP TABLE chunks;
DROP TABLE documents;
