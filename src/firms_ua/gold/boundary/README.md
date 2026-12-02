# boundary

`ukraine_land.geojson`: the Ukraine border polygon clipped to land, used by `gold/land.py` to decide which H3 r6 cells
are forecast targets (centroid on land). Lon/lat, CRS84.

- Built by `firms-ua make-land-boundary --land <ne_10m_land.geojson>` as the intersection of
  - the silver border `silver/boundary/ukraine_adm0.geojson` (geoBoundaries gbOpen UKR ADM0, ODbL, "© OpenStreetMap
    contributors, geoBoundaries"), which includes the 12 nmi territorial sea, and
  - Natural Earth 10 m land (`ne_10m_land.geojson`, public domain), from github.com/nvkelso/natural-earth-vector,
    commit `ace5fed` (2021-12-08), downloaded 2026-11-30.
- Parts under 1 km2 (slivers where the two coastlines disagree, and tiny islands such as Zmiinyi) are dropped.
- Area about 600,000 km2 (the border with the sea: about 640,000 km2). Natural Earth 10 m is coarse along the coast
  (hundreds of metres), well below the r6 cell size (about 35 km2).
- sha256: `07e75b7cf5b25379b86b2f55e0c598beac6669b6c42f50bb3238329e7b2656c1` (checked by a test). `.gitattributes`
  keeps the bytes as-is (`-text`).

To replace it, rebuild the file with the command, update `LAND_NAME` in `land.py`, the hash in the test and this README,
then rebuild `gold_grid_cells` (its `boundary_version` changes, so new snapshots get a new id).
