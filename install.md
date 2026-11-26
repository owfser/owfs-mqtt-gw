# Building, running and testing

## Building

The following packages are required to build the gateway on Debian/Ubuntu:

- `libmosquittopp-dev`
- `libownet-dev`
- `libjsoncpp-dev`

## Running

A sample script and a sample configuration file for starting the gateway automatically are in `init.d`.

The sample configuration translates all detected temperature sensors (DS18B20), discrete inputs (DS2406) and counters (DS2423),
and several particular DS2438 and DS18B20 sensors, so adjust it to your needs.

More examples of device configuration are in `samplecfg.json` and in `sample-netstat.json` (devices in the `/sys` filesystem).

## Testing

To build and run the test, execute:

```
make clean
make BUILD_TEST=1
rm -f owfstestout.log
./tst-owfs-mqtt-gw
```

Then compare the resulting `owfstestout.log` with the reference one:

```
awk -f TstLogCmp.awk owfstestout_good.dat owfstestout.log
```

Note that the test is not cross-platform, so the sample output `owfstestout_good.dat` kept in the repository is for general reference only.
The exact order of devices and controls in it may differ depending on the platform (its libc/libstdc++).
