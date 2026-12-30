# Geospatial data

## Geospatial values

A `GEOMETRY` or `GEOGRAPHY` column is a `BYTE_ARRAY` holding WKB. Unlike every other logical type, its interpreted form is not one shape but four, chosen by `parquet.GeospatialJSONMode`, and the write path takes whichever one the same config renders. Symmetry is by mode rather than by shape: no sniffing, and nothing to guess.

| Mode | Form, read and written | Round trips exactly |
| --- | --- | --- |
| `GeospatialModeHex` (the `GEOMETRY` default) | `{"wkb_hex": "0101…", "crs": "OGC:CRS84"}` | yes |
| `GeospatialModeBase64` | `{"wkb_b64": "AQEA…", "crs": "OGC:CRS84"}` | yes |
| `GeospatialModeHybrid` | both, plus `geojson`; the write path reads the WKB half | yes |
| `GeospatialModeGeoJSON` (the `GEOGRAPHY` default) | a GeoJSON geometry, wrapped in a Feature unless `WithGeospatialGeoJSONAsFeature(false)` | no, see below |

`JSONWriter` is handed the object itself, which is the one case where a primitive column takes a JSON object rather than a scalar. `CSVWriter` has no way to carry an object, so a geospatial cell is the JSON text of that same object.

Both writers read the mode from `parquet.WithGeospatialConfig`—the same option used by `ConvertValue` and `ConvertToJSONFriendly`—so passing the reader's config lets a writer parse back what the reader rendered. Typed `Writer[T]` ignores this option because it accepts raw WKB byte slices directly.

GeoJSON mode cannot always carry the bytes back:

| Limit | Consequence |
| --- | --- |
| `CoordPrecision` defaults to 6, so coordinates are rounded before they are rendered | `WithGeospatialCoordinatePrecision(-1)` turns rounding off, so coordinates round trip exactly |
| The GeoJSON write path always encodes little-endian WKB | a big-endian value writes back as the same geometry in different bytes |
| GeoJSON has no M ordinate | a geometry carrying one is refused on read in GeoJSON and hybrid mode, so it never reaches the write path; hex and base64 carry it untouched in both directions |
| `GeospatialReprojector` transforms to CRS84 one way, with no inverse | a reprojected rendering cannot be written back to its original CRS |

So a read-modify-write in GeoJSON mode can move a coordinate, quietly, at the default precision. The three WKB-carrying modes have no such gap, and raw mode — base64 of the WKB, unchanged in both directions — costs a third to a fifth of what the others do, `BenchmarkGeospatial` measuring all five.

Two edits the write path silently ignores, in any mode. The `crs` and `algorithm` fields a rendering carries are decoration on the way in: the column's own annotation decides them, so changing either and writing the value back does nothing and reports nothing. And in hybrid mode the WKB half is what is stored, so an edited `geojson` beside an unedited `wkb_hex` writes the original geometry — edit one or the other, not both.

For geometries containing only the seven basic types, every mode checks that the bytes it ends up with are one whole WKB geometry and nothing more. That measurement reads structure rather than coordinates, so it covers Z, M and ZM as well as 2D: a `POINT Z` is carried through untouched, and a truncated one is refused. It also holds a container to the ISO rule that its members share its own dimension — a `MultiPointZ` holds `PointZ`, a plain `MultiPoint` holds plain `Point` — and to the OGC rule that a `MultiPoint` holds points and nothing else, which a `GeometryCollection` alone is exempt from. A standardized code above `GeometryCollection`, such as `CircularString` or `TIN`, has no body reader here. When encountered at the root or inside a nested collection, its header is checked and its bytes are preserved; validation stops there because the remaining members and trailing bytes cannot be located.

The check is also the one way the reader can hand you a value it will not take back. Hex and base64 render bytes without parsing them, so a column holding something the check refuses reads back cleanly as `{"wkb_hex": …}` and then fails on the way in: a corrupt value, one written with EWKB's SRID flag, or a geometry whose members disagree with their container on dimension or type — well formed by every other measure, and malformed by the one above. Raw mode moves any of those without inspecting them in either direction.

## GeoParquet

This library supports Apache Parquet geospatial logical types and configurable JSON output through `parquet.ConvertToJSONFriendly`.

Overview:

- `GEOMETRY` stores planar coordinates with optional CRS.
- `GEOGRAPHY` stores spherical coordinates with optional CRS and edge interpolation algorithm.
- Physical storage is WKB in `BYTE_ARRAY` fields.
- CRS defaults to `OGC:CRS84` when not provided.
- GEOGRAPHY algorithms include `SPHERICAL`, `VINCENTY`, `THOMAS`, `ANDOYER`, and `KARNEY`.

Z and M ordinates: the readers take the dimension the type code declares, rather than assuming 2D.

| Value | GeoJSON and hybrid | Bounding box and size walk |
| --- | --- | --- |
| 2D | coordinates | measured |
| Z | coordinates with elevation, `[1, 2, 99]` | measured |
| M, ZM | `wkb_hex` substitute | measured |

RFC 7946 gives a position a third element for elevation and no place for a measure, so a Z geometry has a faithful GeoJSON form and M and ZM do not; rendering them as a position would drop the measure and read as an ordinary point. They are still measured, since the `GeospatialStatistics` bounding box is x and y at every dimension, and a `GeometryCollection` holding a Z or M member is read like any other. One dimension covers a geometry and every part of it, so a `Multi*` or `GeometryCollection` whose member declares another is refused by every reader here, as it already was by the write path. The GeoJSON write path takes the third ordinate back, so a Z geometry rendered as GeoJSON writes back with its elevation, though not always as the same bytes: coordinates are rounded to `CoordPrecision` (6 decimal places by default), and the encoder always writes little-endian WKB; a position of any other length, or one that disagrees with the rest of its geometry, is reported. One Z value keeps the `wkb_hex` substitute all the same: one carrying no position at all, such as an empty `LINESTRING Z`, whose GeoJSON is indistinguishable from an empty 2D geometry and would write back as one. Two malformed shapes stay refused by the header check: a byte order byte other than 0 or 1, and a dimension above ZM, which is what an EWKB flag word such as PostGIS's `0x20000001` sets. The hex, base64 and raw modes carry any bytes and are unaffected.

Geometry types with no reader here: the standardized WKB/SQL-MM type-code space extends through `Triangle` (17), and this library reads the seven basic geometries, `Point` through `GeometryCollection`. A value carrying another recognized code, such as `CircularString`, `PolyhedralSurface` or `TIN`, renders as the `wkb_hex` substitute and contributes no bounding box, while its declared type is retained, so a column chunk holding one still reports it in `geospatial_types`. Such a code is valid, but `geospatial_types` is borrowed from GeoParquet's `geometry_types`, which covers only the seven basic geometries, so a reader may have no branch for it. The write path preserves these bytes unchanged, including when the unsupported type occurs inside nested `GeometryCollection` members. It validates structure up to the unsupported body, then skips the remaining body and trailing-byte checks because their boundaries cannot be measured, so these geometries still round trip through the hex and base64 modes.

Mixed byte orders: each member of a `MultiPoint`, `MultiLineString` or `MultiPolygon` carries its own byte order byte, and the reader honours it, so a legal value mixing the two renders as GeoJSON and contributes to the bounding box.

Member headers: one structure walk measures a value for every reader here, so a member's own header is checked wherever a `GeometryCollection` is rendered as GeoJSON or added to a bounding box. A member whose type does not belong in its container, such as a `LineString` inside a `MultiPoint`, is refused, as is a member carrying a byte order byte other than 0 or 1. Only malformed values reach this: the format requires a `MultiPoint` to hold Points.

Nesting depth: every walk over a `GeometryCollection` recurses once per level, and a level costs nine bytes, so a crafted value could ask for as many stack frames as its length allows. All four walks — the GeoJSON rendering, the bounding box, the structure measure the write path validates with, and the GeoJSON-to-WKB encoder — refuse a value nesting collections more than 32 deep. Data does not nest anywhere near that far.

Empty and non-finite points in GeoJSON:

- `POINT EMPTY`, which WKB spells with NaN ordinates, renders as `{"type":"Point","coordinates":[]}`, as GEOS does, and writes back as `POINT EMPTY`.
- Any other NaN or infinite ordinate has no GeoJSON form, since a JSON number cannot be either, and nor does an empty point inside a `MultiPoint`. Like an M geometry, such a value is reported with `parquet.ErrUnrenderable`: `parquet.ConvertValue` returns the `wkb_hex` substitute with the error, and `parquet.ConvertToJSONFriendly` returns the error alone.

`parquet.BoundingBoxCalculator` follows the same rules as the statistics below:

- `GetBounds` reports no bounds once a value has been added whose coordinates could not be read, and `BoundsUnknown` tells that apart from having been given nothing to measure.
- A NaN ordinate is skipped on its own axis, and `GetBounds` reports no bounds until X and Y each have one.
- `Merge` adds another calculator's bounds one axis at a time, so the bounds of several batches merged equal those of all their values; the writer merges its pages' bounds this way.

Column chunk statistics: the writer reads each value's WKB to build the `GeospatialStatistics` bounding box and geometry type list, on dictionary-encoded and plain pages alike, so a column's statistics do not depend on its encoding. A value the reader cannot read leaves both halves incomplete, and an incomplete statistic is worse than none: a bounding box smaller than the data makes a reader pushing a spatial filter down to it skip rows that match, and a short type list tells a reader the chunk holds only the types it could read.

What each unreadable value costs the chunk:

| Value | Bounding box | Type list |
| --- | --- | --- |
| A truncated body whose header reads, such as a short point | withheld | kept, from its header |
| Bytes with no readable WKB header | withheld | withheld |
| An empty value | withheld | withheld |
| A value that is not bytes at all | withheld | withheld |
| A null, or a page holding no geometries | unaffected | unaffected |

The type list is written in ascending order, so it is identical on every run.

The bounding box leaves out:

- NaN ordinates, one axis at a time as the spec requires, so `POINT EMPTY` adds nothing. A chunk with no X or no Y ordinate has no box.
- `GEOGRAPHY` columns entirely. Their edges are not straight lines, so a box over the vertices can be smaller than the data, and their chunks carry the type list alone. Arrow C++ and parquet-java write no `GeospatialStatistics` for `GEOGRAPHY` at all.

An empty value is not an absent one: parquet spells absence with a null, which is skipped, while WKB has no zero-byte form, so an empty value is one the column holds that neither half can read.

JSON output modes:

| Mode | Output |
| --- | --- |
| Hex | WKB data as hexadecimal strings |
| Base64 | WKB data as base64 strings |
| GeoJSON | RFC 7946 compliant GeoJSON output |
| Hybrid | GeoJSON plus raw WKB |

Defaults are GeoJSON for `GEOGRAPHY` and hex for `GEOMETRY`.

Use `JSONWriter.Write` to write decoded values after marshaling them as JSON.

```go
cfg := parquet.NewGeospatialConfig(
    parquet.WithGeographyJSONMode(parquet.GeospatialModeGeoJSON),
    parquet.WithGeometryJSONMode(parquet.GeospatialModeHex),
    parquet.WithGeospatialHybridRawBase64(true),
    parquet.WithGeospatialGeoJSONAsFeature(false),
    parquet.WithGeospatialCoordinatePrecision(6),
    parquet.WithGeospatialReprojector(func(crs string, gj map[string]any) (map[string]any, bool) {
        return nil, false
    }),
)

result, err := parquet.ConvertGeographyLogicalValue(wkbBytes, geogType, cfg)
if err != nil {
    return err
}
```

The built-in converter reads and writes the seven basic geometries — `Point`, `LineString`, `Polygon`, `MultiPoint`, `MultiLineString`, `MultiPolygon` and `GeometryCollection`, the last nesting up to 32 levels deep — in 2D and with a Z ordinate. A geometry carrying an M ordinate, or a type outside those seven, is not converted: it falls back to raw WKB, with CRS or algorithm metadata where applicable, as does any value whose WKB does not parse. The hex and base64 modes never parse at all, so they carry every one of those untouched. See [Geospatial values](#geospatial-values) for the write side.
