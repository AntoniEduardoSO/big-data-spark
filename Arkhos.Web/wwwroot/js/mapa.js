window.renderizarMapaEvasao = function (dadosArray) {

    console.log(Array.isArray(dadosArray)); // true
    console.log(dadosArray.length);

    const container = L.DomUtil.get("mapa-alagoas");

    if (container && container._leaflet_id) {
        container._leaflet_id = null;
    }

    const map = L.map("mapa-alagoas").setView([-9.5713, -36.7820], 8);

    L.tileLayer("https://{s}.tile.openstreetmap.org/{z}/{x}/{y}.png", {
        attribution: "&copy; OpenStreetMap contributors"
    }).addTo(map);

    const points = dadosArray
        .map(p => [
            Number(p.lat),
            Number(p.lon),
            Number(p.intensity)
        ])
        .filter(p =>
            !Number.isNaN(p[0]) &&
            !Number.isNaN(p[1]) &&
            !Number.isNaN(p[2])
        );

    L.heatLayer(points, {
        radius: 25,
        blur: 15,
        maxZoom: 10,
        max: 3000,
        gradient: {
            0.4: "blue",
            0.6: "cyan",
            0.7: "lime",
            0.8: "yellow",
            1.0: "red"
        }
    }).addTo(map);
};