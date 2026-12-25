// Package leaflet 内嵌 Leaflet 1.9.4 的发布文件（地图库，BSD-2-Clause，许可证在 leaflet.LICENSE）。
//
// 文件取自 npm 的发布包 leaflet-1.9.4.tgz 的 dist/ 和 LICENSE，没有改动；版本和校验和登记在 docs/infra/versions.md。
// 内嵌而不是从 CDN 取：集群和开发机都不一定连得上外网，页面要能离线打开（底图的瓦片另算，见 ADR-0085）。
// 用它的有两处：运维看的骑手地图（internal/opsmap）和用户看骑手在哪的演示页面（cmd/track-demo）。
package leaflet

import (
	"embed"
	"io/fs"
)

//go:embed leaflet.js leaflet.css leaflet.LICENSE
var files embed.FS

// FS 返回 leaflet.js、leaflet.css 和 leaflet.LICENSE 三个文件。
func FS() fs.FS { return files }
