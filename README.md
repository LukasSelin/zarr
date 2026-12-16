# zarr

Zarr version 3 for Go, standard library only.

A Zarr store is N-dimensional arrays cut into chunks, each chunk encoded
and kept under its own key: `height/zarr.json` says what the array is, and
`height/c/3/7` holds one chunk of it. The same store can be a directory,
an object store or memory, and it can be read from Python (`zarr`,
`xarray`), JavaScript, Rust and Julia.

```go
s := zarr.NewDirStore("world.zarr")
root, _ := zarr.CreateGroup(ctx, s, "", map[string]any{"seed": seed})
h, _ := root.CreateArray(ctx, "height", zarr.ArrayOptions{
	Shape:          []int{512, 1024},
	ChunkShape:     []int{64, 64},
	DataType:       zarr.Float32,
	Codecs:         []zarr.Codec{zarr.BytesCodec{Endian: zarr.Little}, zarr.GzipCodec{Level: 5}},
	DimensionNames: []string{"y", "x"},
})
err := zarr.Write(ctx, h, nil, nil, heights)         // the whole array
row, err := zarr.Read[float32](ctx, h, []int{100, 0}, []int{1, 1024})
```

## What it has

| Part of the specification | Here |
|---|---|
| Arrays, groups, attributes, dimension names | yes |
| `bool`, `int8`-`int64`, `uint8`-`uint64`, `float32`, `float64` | yes |
| `float16`, `complex*`, `r*` raw types | no |
| Regular chunk grid | yes |
| `default` and `v2` chunk key encodings, `/` or `.` | yes |
| `bytes` codec, either endian | yes |
| `gzip`, `crc32c` codecs | yes |
| `zstd` | in [`zstd`](zstd), a module of its own |
| `blosc` | not in the standard library; register one with `RegisterCodec` |
| `numcodecs.shuffle`, which the specification does not have | yes: `ShuffleCodec`, as zarr-python's `zarr.codecs.numcodecs.Shuffle` |
| `numcodecs.zlib`, `numcodecs.gzip` | yes: `ZlibCodec`, and `GzipCodec` |
| `transpose` codec | no |
| `sharding_indexed` codec, index at either end | yes: `ArrayOptions.ShardShape`, or a `ShardingCodec` of your own |
| Extensions with `must_understand: false` | ignored, as the specification allows |
| Storage transformers | refused |
| Zarr version 2 (`.zarray`, `.zgroup`, `.zattrs`) | read, not written: see [below](#zarr-version-2) |

Chunks that hold nothing but the fill value are deleted rather than
written, as zarr-python does; set `Array.WriteEmptyChunks` to keep them.

## Growing an array

`Append` writes after the end of an array along one axis and grows it;
`Resize` sets its shape outright:

```go
fwi, _ := root.CreateArray(ctx, "fwi", zarr.ArrayOptions{
	Shape:      []int{0, 250, 620}, // time, y, x
	ChunkShape: []int{32, 250, 620},
	DataType:   zarr.Float32,
	FillValue:  math.NaN(),
})
day, err := zarr.Append(ctx, fwi, 0, grid) // grid is 250 by 620 long
```

`Append` writes the chunks before the metadata, so one that fails part way
leaves the shape as it was. Growing writes nothing but the metadata: no
chunk holds anything past the end of its array, `WriteChunk` included, so
what is past the old end reads as fill. Shrinking deletes the chunks past
the new end and fills the ones it cuts through before writing the metadata.
A handle on the array keeps its shape until `Refresh`, and nothing stops two
writers growing one array at once: one of them would lose.

## Walking and deleting

`Store.List` calls a function with every key under a prefix, so a hierarchy
can be walked without holding all of it:

```go
var bytes int
err := s.List(ctx, "fwi/", func(key string) error {
	b, err := s.Get(ctx, key)
	bytes += len(b)
	return err
})
```

A prefix is a string and not a path: `"height"` is also the keys of
`"heightmap"`, and `""` is everything the store holds. Pass `path + "/"` for
everything under a node.

One level at a time is `zarr.ListDir`, which uses the store's own `ListDir`
where there is one - a bucket rolls a level up with a delimiter, a directory
reads one directory - and derives it from `List` where there is not, reading
every key under the prefix to do it. `Group.Children` is the nodes directly
in a group, with what each one is:

```go
for _, c := range children { // [{fwi array} {isi array} {sub group}]
	fmt.Println(c.Name, c.Type)
}
```

It costs a listing and a read of the metadata of each name, not a walk of
every chunk under the group.

`Delete` removes a node and everything under it:

```go
err := zarr.Delete(ctx, s, "fwi/isi") // or isi.Delete(ctx), root.Delete(ctx)
```

The metadata goes first, so a delete that fails part way leaves keys that
nothing opens rather than an array whose missing chunks read as the fill
value; doing it again clears what was left. It never reads the metadata, so
a node this package cannot open goes too. The root, `""`, is the whole
store. A `DirStore` keeps the directories a node was in, empty; nothing
reads them, and `List` does not yield them.

`Store` gained `List` in v0.3.0. A store of your own needs it, and may add
`ListDir`; `storetest.Run` checks either against the contract.

## Stores in S3

`github.com/LukasSelin/zarr/s3` is a module of its own, so that the core
needs nothing past the standard library. Its `Store` is a `RangeGetter`: a
sharded array is read a shard's index and the chunks it needs at a time,
and a shard's index at its end is one request. It is a `DirLister` too,
listing one level of a hierarchy with the delimiter S3 rolls a level up by.
A region read has as many requests in flight as `Array.Concurrency`, so the
30 to 50 ms of a GET is waited out sixteen keys at a time by default rather
than one.

```go
cfg, _ := config.LoadDefaultConfig(ctx)
s := s3.New(awss3.NewFromConfig(cfg), "my-bucket", "fwi.zarr")
```

S3 answers a read of a key that is not there with 403 rather than 404 unless
the reader may `s3:ListBucket`, and a chunk never written is then an error
rather than fill; `List` and `ListDir` do not work at all without it. Grant
it along with `s3:GetObject`. The core builds with Go 1.23; the S3 module
needs 1.24. It held `aws-sdk-go-v2/service/s3` at v1.96.2, the last before
the SDK asked for 1.24, until govulncheck found GO-2026-5764 in the
eventstream protocol under it: the fix is service/s3 v1.97.3, which asks
for 1.24, so that is what the module builds with now.

## Stores in Google Cloud Storage

`github.com/LukasSelin/zarr/gcs` is a module of its own, over
`cloud.google.com/go/storage`. It is what the S3 store is: a `RangeGetter`,
a shard's index at its end being one request, and a `DirLister`, listing
one level with the delimiter `/`.

```go
c, _ := storage.NewClient(ctx)
s := gcs.New(c.Bucket("my-bucket"), "fwi.zarr")
```

A key that is not there is `storage.ErrObjectNotExist`, which is
`ErrNotFound`. GCS answers a read in a bucket that is not there the same
way, so opening a node in a misspelt bucket is `ErrNotFound`; a listing says
the bucket is missing. The client retries an upload only if told it is
idempotent, which a `Set` is: give the handle
`Retryer(storage.WithPolicy(storage.RetryAlways))` to have one retried. An
object stored with `Content-Encoding: gzip` is served whole whatever range
is asked for, so a range of it is an error: store shards without it. The
module needs Go 1.26, as `cloud.google.com/go/storage` does from v1.69.

## Stores in Azure Blob Storage

`github.com/LukasSelin/zarr/azblob` is a module of its own, over
`github.com/Azure/azure-sdk-for-go/sdk/storage/azblob`, and a store of the
blobs in one container:

```go
c, _ := container.NewClient("https://account.blob.core.windows.net/fwi", cred, nil)
s := azblob.New(c, "fwi.zarr")
```

It is a `DirLister`, listing one level with the delimiter `/`, and a
`RangeGetter`; but Blob Storage has no range for the last bytes of a blob,
so the index at the end of a shard costs a read of the blob's properties
and then of the range, asked for on condition that the blob is still the
one the properties were of. A chunk in a shard is one request. A
`BlobNotFound` is `ErrNotFound`; a `ContainerNotFound` is an error. A
`Delete` takes a blob's snapshots with it, as Blob Storage will not delete
one without them. The module needs Go 1.26, as `golang.org/x/net` v0.60.0
under the SDK does: it has the fixes govulncheck asks for.

## Stores over HTTP

`zarr.NewHTTPStore` reads a hierarchy published as static files - a web
server, a CDN, the public endpoint of a bucket - with nothing but
`net/http`. It is read only: `Set` and `Delete` return `ErrReadOnly`, so
`Write`, `CreateArray` and `Delete` do too.

```go
s, err := zarr.NewHTTPStore("https://example.com/fwi.zarr", nil) // or an *http.Client
a, err := zarr.OpenArray(ctx, s, "isi")
```

The key `isi/c/0/0` is a GET of `https://example.com/fwi.zarr/isi/c/0/0`,
each segment escaped; a query in the base URL, such as a signature, goes
with every request. A server that wants headers gets them from the
client's `Transport`. Plain HTTP cannot list, so `List` is an error
wrapping `errors.ErrUnsupported`, and so are `ListDir`, `Group.Children`
and `Delete`: open the arrays of a group by name.

It is a `RangeGetter`. A range must come back a 206 whose `Content-Range`
is the range asked for, of that many bytes; a 416 is a range outside the
value. A server that ignores `Range` answers 200 with the whole value, and
the range is cut out of it rather than trusted: right, but each range
costs a read of the value up to its end. Serve shards from one that
honours `Range`.

404 and 410 are a key that is not there, which reads as fill. 403 is an
error, saying why, unless `ForbiddenIsNotFound` is set: some hosts, the
public endpoint of a bucket that may not be listed among them, answer 403
for a key that is not there, and with it set a chunk the server forbids
reads as fill. `MaxObjectBytes`, 4 GiB unless set, is the most one value
is read to, so a server cannot make a read allocate without bound.

## A store for satellite and weather series

[`github.com/LukasSelin/zarr/geodb`](geodb) is a module of its own built on
this package: satellite scenes on each tile's grid with composites, gridded
weather, and parcels, with the statistics of each parcel in each scene and
the weather at each parcel worked out at ingest, so that the history of a
parcel or a pixel is a few chunk reads. It has a chunk cache that is a
`Store`, and an HTTP server, `geodb/cmd/geodbd`.

## zstd

zstd is not in the standard library, so its codec is a module of its own,
[`github.com/LukasSelin/zarr/zstd`](zstd), with the pure Go compressor of
[klauspost/compress](https://github.com/klauspost/compress). Importing it
registers the codec, so arrays that use zstd open:

```go
import zstd "github.com/LukasSelin/zarr/zstd"

Codecs: []zarr.Codec{zarr.BytesCodec{Endian: zarr.Little}, zstd.Codec{Level: 3}},
```

A zstd chunk is held to what a gzip chunk is. A codec of your own can be
too: one that is a `LimitedBytesDecoder` is told the most a chunk may
decode to, and one that is a `BoundedBytesEncoder` says the most it
encodes to, for the codecs after it.

## Shuffle

A compressor sees a float field as elements that differ in every byte. The
shuffle codec lays the bytes out by their place in an element instead - every
first byte, then every second - so that the high bytes of a smooth field,
which hardly change, become long runs that deflate well:

```go
Codecs: []zarr.Codec{
	zarr.BytesCodec{Endian: zarr.Little},
	zarr.ShuffleCodec{ElementSize: zarr.Float32.Size()},
	zarr.GzipCodec{Level: 5},
},
```

`ElementSize` has to be given because a bytes-to-bytes codec is handed
nothing but bytes: it cannot be told the data type. It is
`numcodecs.shuffle`, which the version 3 core specification does not have and
zarr-python writes as `zarr.codecs.numcodecs.Shuffle`.

## Shards

One object a chunk is a great many files at scale: a 16 000 by 8 000 map in
chunks of 64 is 31 250 of them for every field. A sharded array keeps many
chunks in one object, with an index of where each is:

```go
h, _ := root.CreateArray(ctx, "height", zarr.ArrayOptions{
	Shape:      []int{8000, 16000},
	ChunkShape: []int{64, 64},   // what is read and written
	ShardShape: []int{1024, 1024}, // what is stored: 256 chunks each
	DataType:   zarr.Float32,
	Codecs:     []zarr.Codec{zarr.BytesCodec{Endian: zarr.Little}, zarr.GzipCodec{Level: 5}},
})
```

`Read` from a store that is a `RangeGetter` - `DirStore` and `MemoryStore`
both are - reads a shard's index and then only the chunks it needs. `Write`
writes whole shards, as zarr-python does: a region that covers part of a
shard reads the rest of it and writes it all back.

## Chunks at once

`Read`, `Write`, `Resize` and `Append` work on up to `Array.Concurrency`
stored objects at once, sixteen by default. A read of 508 chunks over a
store whose round trip is 40 ms takes 508 of them one at a time - twenty
seconds of nothing but waiting - and sixteen at a time it is about one.
Decoding a chunk is microseconds, so the number to pick is how many
requests the store will bear, not how many cores there are.

```go
h.Concurrency = 64 // an object store far away
h.Concurrency = 1  // one at a time, as this package once did
```

Each object in flight is held in memory, and a gzip writer besides when
writing, so an array of large shards read from a store that cannot do
ranges wants a smaller number. The order chunks are fetched in is not
defined, and a `Write` that fails part way has written some of the stored
objects it covers and not others.

Regions that do not overlap may be written from as many goroutines as you
like, through one handle on the array or several, even where they share a
chunk or a shard: a `Write` that covers part of a stored object reads it,
patches it and writes it back under a lock of that object's own. The lock
is in the process, so two processes - or two machines - writing regions
that share a stored object can still lose one of them; split such work
along `ChunkShape`, or `ShardShape` if the array is sharded.

## Geographic data

[`geozarr`](geozarr) keeps data tied to places on the earth, in the two
shapes it comes in. A `Raster` is an array whose last two dimensions are
rows and columns, with a CRS and an affine transform written as GeoZarr's
`proj:` and `spatial:` attributes and GDAL's `_CRS` (and, with
`Coordinates`, the `x`, `y` and `spatial_ref` arrays xarray and rioxarray
read):

```go
r, _ := geozarr.CreateRaster(ctx, root, "dem", geozarr.RasterOptions{
	Width: 10980, Height: 10980, DataType: zarr.Float32,
	CRS:       geozarr.CRS{EPSG: 32633},
	Transform: geozarr.NorthUp(500000, 6000000, 10, 10),
	ChunkSize: 256, ShardSize: 2048,
})
err := geozarr.Ingest(ctx, r, func(b geozarr.Block, dst []float32) error {
	return src.ReadInto(b.Window, dst) // one shard, written once
})
v, win, err := geozarr.ReadBBox[float32](ctx, r, nil, geozarr.BBox{...})
s, _ := geozarr.NewSampler[float32](r, 256)
h, ok, err := s.At(ctx, nil, x, y)
```

`Ingest` asks for the raster one stored object at a time and writes as many
at once as `Concurrency`, so nothing is read back: a 4096 by 4096 float32
raster goes in six to seventeen times faster than by row strips. A
`Sampler` keeps the chunks it has decoded; a point in one of them is half a
microsecond.

`Units` are places that are not on a grid - regions, postcodes, the cells
of a discrete global grid - by int64 id and bounding box, and a `Variable`
is an array along them, `[time, unit]` say, chunked so that one unit's
series is one chunk (`ReadUnit`, `ReadUnits`). `Zonal` gathers the count,
sum, minimum and maximum of a raster's pixels for each unit from a raster
of unit ids on the same grid, and `Units.Column` lines them up to write.
The package does not reproject.

## Zarr version 2

A node with no `zarr.json` is opened from its version 2 metadata, the
`.zarray` or `.zgroup` and the `.zattrs` beside it, so `OpenArray`,
`OpenGroup`, `Children`, `OpenArrays`, `Read` and `ReadChunk` work on a
store zarr-python 2 or xarray wrote, and `Metadata().ZarrFormat` is 2:

```go
era, _ := zarr.OpenArray(ctx, s, "t2m") // a .zarray: "<f4", zlib
t, err := zarr.Read[float32](ctx, era, []int{0, 0, 0}, []int{1, 721, 1440})
names := era.DimensionNames() // [time latitude longitude], from _ARRAY_DIMENSIONS
```

| `.zarray` | Here |
|---|---|
| `dtype` | `b1`, `i1`-`i8`, `u1`-`u8`, `f4`, `f8`, either byte order |
| `fill_value` | numbers, `"NaN"`, `"Infinity"`, `"-Infinity"`; `null` is zero |
| `order` | `"C"` and `"F"` |
| `dimension_separator` | `.` and `/` |
| `compressor` | `zlib`, `gzip`, null; `zstd` with the [`zstd`](zstd) module imported |
| `filters` | `shuffle`, null |
| `.zmetadata` | not read: each node's own metadata is |

A compressor or filter whose `id` is `blosc` is the codec registered as
`numcodecs.blosc`, given its configuration without the `id`, and so for any
other: there is no blosc here, so it does not open until one is registered.
The metadata an array opens with is what version 3 would have:
`Metadata().Codecs` of `"F"` order begins with a `transpose`, and the
compressor and filters are codecs after `bytes`. xarray keeps dimension
names in the attribute `_ARRAY_DIMENSIONS`, which version 2 has no place
for; where it names every dimension it is `DimensionNames`, and it stays an
attribute too.

Nothing is written in version 2. `Write`, `WriteChunk`, `Resize`, `Append`
and `SetAttributes` on a version 2 node, and creating a node in a version 2
group, are an error wrapping `ErrZarrV2`. Opening a node that is not there
reads `zarr.json`, `.zarray` and `.zgroup`, one request each, and a version
3 node `zarr.json` alone, as before. `DirStore` lists the four version 2
metadata files, though they begin with a dot, so that `Delete` finds them;
it deletes a node's `.zarray` and `.zgroup` first, as it does `zarr.json`.

## Stores that are not trusted

Metadata, chunks and shards that are malformed are an error, never a
panic, and a store cannot make a read allocate more than its metadata
implies, times `Array.Concurrency` - which is a Go field, so nothing a
store holds can raise it. An array does not open if its shape counts more elements than an
int, or if a chunk, a shard or a shard's index would be more than 2 GiB. A
gzip or zlib chunk may inflate to no more than its elements take, through
the codecs before it. A shard's index must put every chunk inside the shard,
clear of the index and of every other chunk. A region read is made whole
in memory, so look at the shape of an array from a stranger before reading
all of it.

The fuzz tests hold this: metadata of either version, each codec, a shard
and its index, an array of either version opened and read from a store of
fuzzed keys, and a range read from a server that answers as it likes, none
of which may panic or allocate past a bound. `go test` runs their seeds and
`testdata/fuzz`; to fuzz one:

```sh
go test -run '^$' -fuzz '^FuzzOpenAndRead$' -fuzztime 5m .
```

`bench_test.go` has Write and Read of a 512 by 1024 float64 array in chunks
of 64 at gzip 5, with and without shards of 16 chunks, a 3 by 3 region from
shards in a directory, ReadChunk and WriteChunk, and a chunk shuffled and
unshuffled.

## Against zarr-python

`TestZarrPython` has zarr-python write every case in
`testdata/interop/cases.json` for this package to read, and reads back with
zarr-python every case this package writes: every data type, both endians,
gzip, crc32c and `numcodecs.shuffle` alone and together, NaN and infinite
fills, both separators, a scalar, a nested group, dimension names, a
`uint64` attribute, and shards with the index at the end, at the start, and
with a codec after the shard. The cases of `"zarr_format": 2` zarr-python
writes in Zarr version 2, for this package to read and not to write back:
every data type, both endians, zlib, gzip and shuffle, both separators,
Fortran order, a scalar, a nested group and `_ARRAY_DIMENSIONS`. It is
skipped unless `ZARR_PYTHON` names a Python with `zarr` and `numpy`:

```sh
python -m venv .venv && .venv/bin/pip install zarr numpy
ZARR_PYTHON=.venv/bin/python go test -run ZarrPython .
```

Last run against zarr-python 3.4.0, numcodecs 0.17.0, numpy 2.5.3.

`TestGeoPython` in `geozarr` does the same for rasters, with
`testdata/interop/geozarr.py`: xarray and rioxarray read the rasters
`geozarr` writes, a plain one and a sharded one with a band dimension, and
find their CRS, transform, `x` and `y` and pixels; GDAL's Zarr driver,
through rasterio, finds the CRS in `_CRS` and in `proj:`, each alone, and
the geotransform in `x` and `y`. Then rioxarray writes a raster and
`OpenRaster` reads it through its `grid_mapping`. rioxarray writes the CRS
as WKT1, which `OpenRaster` keeps as its EPSG code; GDAL 3.12 cannot read a
sharded array, and without `Coordinates` it finds the CRS but not the
geotransform. It is skipped unless `GEOZARR_PYTHON` names a Python with
`zarr`, `xarray`, `rioxarray` and `rasterio`:

```sh
.venv/bin/pip install zarr xarray rioxarray rasterio
GEOZARR_PYTHON=.venv/bin/python go test -run GeoPython ./geozarr
```

Last run against xarray 2026.9.0, rioxarray 0.23.0, rasterio 1.5.2 with
GDAL 3.12.2, zarr-python 3.4.1.

### Speed against zarr-python

`pycompare` times this package beside zarr-python 2 and 3 on the array the
[zarr-python 3 release](https://zarr.dev/blog/zarr-python-3-release/)
timed: a write and a read of a float64 array of 1 GiB, of shape
(512, 512, 512) in chunks of (512, 512, 8), on the same bytes and with the
same codec in each. The data is a field measured to a tenth, with noise on
it, which zstd stores in about 28% of its size. Seconds, the median of 5
runs, on an AMD Ryzen 9 3900X under Windows 11:

| store | codec | op | zarr-python 2.18.4 | zarr-python 3.4.2 | zarr (Go) | Go against 3.4.2 |
|---|---|---|---:|---:|---:|---:|
| memory | none | write | 1.22 | 1.26 | **0.36** | 3.5× faster |
| memory | none | read | 0.69 | 0.69 | **0.38** | 1.8× faster |
| memory | zstd | write | 4.83 | 1.22 | **0.94** | 1.3× faster |
| memory | zstd | read | 2.40 | 0.91 | **0.85** | 1.1× faster |
| dir | none | write | 1.34 | 1.00 | **0.44** | 2.3× faster |
| dir | none | read | 1.64 | 0.99 | **0.54** | 1.8× faster |
| dir | zstd | write | 5.07 | 1.27 | **1.00** | 1.3× faster |
| dir | zstd | read | 2.88 | 1.08 | **0.88** | 1.2× faster |

Without a codec this package is 1.8 to 3.5 times as fast as zarr-python 3,
at 2.6 to 3.1 GB/s each way in memory. With zstd it writes 1.3 times
faster and reads 1.1 to 1.2 times faster; that is where zarr-python 3 made
up most ground on 2, by compressing in a thread pool. Each library ran
with its own default concurrency. These are local stores, so they time
each library's own work; the release timed S3, where the network is most
of it, and `pycompare` runs that too.

```sh
cd pycompare
python -m venv .venv3 && .venv3/bin/pip install zarr numpy s3fs
python -m venv .venv2 && .venv2/bin/pip install zarr==2.18.4 "numcodecs<0.16" numpy s3fs
python compare.py --python .venv3/bin/python --python .venv2/bin/python
```

[pycompare/README.md](pycompare/README.md) says what each run does, and
[BENCHMARKS.md](BENCHMARKS.md#against-zarr-python) has the uniform random
data as well, which no codec compresses.

## Checks

`make check` runs what CI runs, over all five modules - the root, `s3`,
`gcs`, `azblob` and `zstd` - and `make tools` installs the two that are not in the toolchain:

| Check | What it is for |
|---|---|
| `make fmt-check` | gofmt, in every module |
| `make lint` | golangci-lint, configured by `.golangci.yml` at the root |
| `make test` | `go test -race`, every module |
| `make vuln` | govulncheck, against the modules and the standard library of the Go each `toolchain` line names |
| `make fuzz` | each fuzz target for `FUZZTIME`, 30s by default |
| `make tidy` | `go mod tidy` in each module |
| `make update-go` | each `toolchain` line to the newest patch release of its Go minor, each requirement with a vulnerability the code calls to the version that fixes it, then `make tidy` |
| `make published` | `s3`, `gcs`, `azblob` and `zstd` built and tested as a consumer gets them: without their `replace`, against the tag of the core they require |

`gcs`, `azblob` and `zstd` keep a `replace` of the core with the directory above them,
so that their tests run against the core beside them; `s3` has none, and
its tests run against the tag it requires. Go ignores a
`replace` in a dependency, so what a consumer gets is the core their
`require` names; `make published`, and the CI job of the same purpose,
fail if that is not a tag, or is a tag without what the sub-module uses.

## Releasing

The core is tagged `vX.Y.Z` and each sub-module `s3/vX.Y.Z`,
`gcs/vX.Y.Z`, `azblob/vX.Y.Z` or `zstd/vX.Y.Z`. Tag the core first; then raise the sub-modules' `require` of
the core to that tag, if they need it, and commit; then tag the
sub-modules on that commit. `make published` passes only once the core tag
they require exists.

Every package's `TestMain` verifies with
[goleak](https://github.com/uber-go/goleak) that no test left a goroutine
running: `Read`, `Write` and `Resize` start a worker per stored object and
must gather every one of them back, whether the work finished, a chunk
failed to decode, or the caller's context was cancelled. With `-race`
beside it, goleak says a goroutine outlived its call and the detector says
what it touched while it did.

govulncheck reports the standard library as well as the modules, so a Go
toolchain behind on its patch releases shows up as a finding of its own.
Each `go.mod` asks for a patch release of Go 1.26 by its `toolchain` line. CI builds,
tests and scans each module with that Go, and `make vuln` scans with it
whatever Go is installed, so the standard library reported is the one CI
builds with. Go 1.25 gets no more fixes now that 1.27 is out. The
`toolchain` line is ignored in a module that is not the main one, so it
asks nothing of anyone who imports this; the `go` line, the oldest Go a
module needs, is what they get. The fuzz job alone runs Go 1.27.1:
before it, the fuzzer can fail a run that found nothing
([golang/go#75804](https://github.com/golang/go/issues/75804)). CI runs the scan weekly as well as
on every push, because a vulnerability is usually published long after the
code that has it was written.

Dependabot keeps what each module requires current, but not the
`toolchain` line ([dependabot/dependabot-core#9527](https://github.com/dependabot/dependabot-core/issues/9527)),
nor a module required only indirectly, such as `golang.org/x/net` under the
cloud SDKs. When either has a fix the repository has not taken, govulncheck
fails every pull request, whatever it changes. So on each pull request
Dependabot opens, `.github/workflows/dependabot-tidy.yml` runs
`make update-go` and pushes what it changes: the toolchain line to the
newest patch release of its Go minor, a requirement with a vulnerability
the code calls to the version that fixes it, and `go mod tidy` over every
module, which pycompare needs whenever `s3` or `zstd` moves. A new Go minor,
or a vulnerability with no fix yet, is left to a person; the log says which.
That push starts CI on its own only if the Dependabot secret
`DEPENDABOT_TIDY_TOKEN` holds a fine-grained token with read-and-write
Contents on this repository. Without it the push is made with
`GITHUB_TOKEN`, and CI waits for "Approve workflows to run" on the pull
request.

The linters beyond the default set are chosen for what breaks rather than
for taste: `bodyclose`, `contextcheck`, `errorlint`, `gosec`, `makezero`,
`nilerr` and `noctx`, with gocritic held to its `diagnostic` tag.
`.golangci.yml` says why each exclusion is there.
