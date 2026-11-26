# owfs-mqtt-gw

owfs-mqtt-gw is a bidirectional gateway/translator of data between owfs and mqtt

The gateway scans the items of the hierarchical owfs (1-wire file system) and sends the (changed) values of its items to an mqtt message broker;
at the same time it monitors mqtt events and writes the relevant incoming data to the corresponding files of the file system.

The gateway can work with the OWFS file system created by the owfs FUSE service (not recommended), as well as directly with owserver
through the libownet dynamic library (the reliable and recommended way). The gateway can also work with an arbitrary file system (for example, sysfs mounted at `/sys/`).

Mqtt support is implemented with the libmosquittopp library; topic naming follows the HomA conventions <https://github.com/binarybucks/homA/wiki/Conventions>
with the non-json extensions by WirenBoard <https://github.com/wirenboard/conventions/blob/main/README.md>

The rules of polling and data translation are flexibly configurable.

## Command line options

The gateway supports the following command line options:

- `-c` sets the name of a configuration file in json format. The option may be given several times, then the gateway works with several configurations simultaneously
  - optional, the default is `/etc/owfs-mqtt-gw.conf`

- `-s` sets the identifier the gateway writes its syslog records with
  - optional, the default is owfs-mqtt-gw

- `-f` sets the name of a file to write the log to instead of syslog
  - optional; if it is not given, the log goes to syslog
  - if the file can not be opened, the gateway does not start
  - on SIGHUP the gateway reopens the log file (for log rotation, e.g. by logrotate)
  - messages of level ERR and above are also written to stderr (in `-d` mode it is redirected to `/dev/null`)

- `-l` sets the maximum logging level of the gateway; possible values are EMERG, ALERT, CRIT, ERR, WARNING, NOTICE, INFO, DEBUG
  - optional; without it messages up to the INFO level go to syslog, and messages of all the levels including DEBUG go to the log file (`-f`)
  - a given level applies both to syslog and to the log file, regardless of the order of the `-l` and `-f` options; with any other value the gateway does not start
  - a number may be given instead of a level name, but it sets a bit mask of levels rather than a level (bit N is level N: 0 - EMERG, ..., 7 - DEBUG),
    for example, 255 enables all the levels, and 7 - only EMERG, ALERT and CRIT

- `-d` tells the gateway to keep running in the background (daemon mode) after the start
  - optional
  - the process detaches from the terminal (a new session), stdin/stdout/stderr are redirected to `/dev/null`
  - the working directory is not changed, so relative paths in `-f`, `-P` and `base_path` keep their meaning

- `-P` sets the name of a file where the gateway stores its process id at start
  - optional
  - the file is locked for the whole run time of the gateway; if it is locked by another instance, the gateway does not start (exit code 1)
  - a file left by a finished instance does not prevent the start; the gateway removes the file when it exits

- `-O` sets the file name of the libownet dynamic library used to connect to owserver
  - optional; by default the gateway loads libownet-3.2.so.4, and if it is missing - libownet.so

- `-h` prints a brief help on the options and exits

## Configuration

The gateway is configured with json files. An owfs-mqtt-gw process can use several configuration files simultaneously/in parallel. A separate gateway instance is started for each configuration file.

If any configuration file fails to load, the gateway does not start. The instances are started one by one: an instance which fails to initialize its access to owfs
is skipped; if the mqtt broker of an instance is unavailable at start, the connection is retried every 60 seconds, and the next instances are not started until it is established.

General principles of the configuration file:

1. The top level holds the general parameters of a gateway instance, among them the `devices` array - the list of devices and their description templates. Each device holds its parameters and the `controls` array -
   the list of the controls of the device. The configuration of a device is built from a file system item, and mqtt topics are then bound to it.

2. Each device in the configuration file must have an `id` - an identifier matching a file system object, or a mask matching several identifiers (the mask is a case-insensitive regular expression). If the identifier covers several devices, its configuration is used as a description template, and all its parameters are applied as defaults to all the matching templates and devices listed in the configuration file after it.

3. A device starts working (is activated) when it actually exists (appears) in the file system and all the controls (`controls`) of its final configuration (the result of combining the parameters of all the applicable templates) are accessible: the files for reading and for writing exist (including the separate `"level"`/`"edge"`/`"fall"` file) and `init_val` is written successfully. Otherwise the device is not activated and is checked again at the next scan; a check failure is logged once, its repetitions - at DEBUG level only.

   Devices given by a name rather than a mask (an id without regular expression constructs, with at most one dot, matching `scan_mask`) are known to the gateway from the first scan, even if they are absent from the file system: errors in their configuration are reported at once. Write a template which must not be taken for a device name with an explicit regular expression construct, for example `"28[.].*"` (an id with two or more dots, for example `"28............."`, is not taken for a name).

   A device appears in mqtt at its first activation, and a device with `persist`: 1 - as soon as the gateway knows about it (one given by a name - from the first scan, even if it is absent; one found by a mask - from its first discovery, even if its check has failed). Once it has appeared, the device stays in mqtt until the gateway stops. While it is not working, an error is published to the `./meta/error` subtopic of each of its controls according to the access mode of the control: r (read only), w (write only) or rw; the values remain the last published ones, and the subscriptions to `./on` are kept. A command received for a non-working device makes the gateway check it immediately, without waiting for a scan: if the check passes, the device is activated and the command is executed, otherwise the command is ignored (with an error in the log). The errors are cleared on activation.

   When stopping, the gateway removes from mqtt all the topics of the devices present there, except for the publication time (`/controls/Time`).

4. Potentially the gateway can work with any 1-wire devices supported by the owfs project; however, the supplied sample configuration file does not describe all the possible/supported devices. If your device (type) is not in the configuration, add it yourself using this description and the examples (and send it to the author with a description, for the collection).

For details see the sample configuration files in the project. Some questions about configuration files I may be able to answer, occasionally and not right away, from the address owfsmqttgw.sthamster@neverbox.com

## Description of the configuration file parameters

### General parameters of a gateway instance

- `base_path` - the file system path scanned for matches with device identifiers or templates; the default is `"/mnt/1wire/"`

- `owfs_server` - the address of owserver; if it is given, the gateway scans the owfs file system through it, otherwise the gateway works through the ordinary file system

  With `owfs_server` the `base_path` parameter is a path inside owserver rather than in the file system (for example, `"/uncached"`, as in `init.d/owfs-mqtt-gw.conf`):
  the default `"/mnt/1wire/"` does not suit it, so `base_path` has to be given explicitly.

- `scan_mask` - the file mask used to look for devices in `base_path`; the default is `"??.????????????"` (file system matching rules are used)

- `create_path` - 1 enables creation of paths when working with an ordinary file system; 0 or 1, the default is 0. If `owfs_server` is given, the parameter is ignored
  (with a warning in the log). With the value 1:

  - at start the gateway creates `base_path` along with the intermediate directories if it is not accessible; if it can not be created, the gateway instance with this configuration does not start;
  - the devices given in `devices` by a name rather than a mask (see item 3 above) are checked at every scan, even if their directories do not exist: the write access
    check creates the files and the directory. Disabled (`disabled`) devices are not created;
  - the file of a control with `write` is opened for writing, and if it does not exist, it is created empty, together with the device directory if necessary: both at device activation
    and at every write of a value. If the file can be neither opened nor created, the device is not activated (or is deactivated), and the attempt is repeated at the next scan;
  - the file of a control with `read` is only opened for reading and is never created: if that is impossible, the device is not activated (or is deactivated).
    For a control with both `read` and `write` the write is checked first (the file is created), then the read;
  - an empty file means that there is no value yet: it is not published, and this is not an error (without `create_path` an empty file is a read error);
  - directories are created with mode 0755, files - 0644 (subject to the umask of the process).

- `mqtt_host`, `mqtt_port`, `mqtt_keepalive`, `mqtt_cli_id` - optional parameters of the connection to the mqtt broker. The defaults: `"localhost"`, 1883, 60 (seconds), `"owfs"`

  The ids of the clients of one broker must differ: the broker drops the previous connection of a client with the same id, and two gateway instances
  with the same `mqtt_cli_id` would keep reconnecting. So the default of `mqtt_cli_id` depends on the number of the configuration in the order of the `-c` options:
  it is `"owfs"` for the first configuration, `"owfs2"` for the second one, `"owfs3"` for the third one etc. (an empty string is the same as no parameter). A given id
  is used as it is: it must not be equal to the ids of the other configurations and of the other clients of the same broker.

  A lost connection to the broker is restored automatically: the attempts are repeated with pauses from 1 to 10 seconds, the loss and the restoration of the connection are logged.

  The session with the broker is not persistent (and a broker restarted without persistence loses the retained topics as well), so after a reconnection the gateway publishes the meta topics of the devices again,
  restores the subscriptions to `./on` and polls the working devices at once, publishing all the control values (including unchanged ones) and the time; for non-working devices
  present in mqtt the meta topics and the control errors are published, and their values - at the first poll after the reactivation. The values which could not be published
  without the connection are published by the next poll.

- `mqtt_username`, `mqtt_password` - optional user name and password for authorization at the mqtt broker (strings). By default they are not set, and the gateway connects
  without authorization. A name without a password is allowed, a password without a name is a configuration error. The password is stored in the configuration file in clear text (restrict
  the access rights to the file) and is never written to the log.

  If the broker refuses the authorization (the answers `"bad user name or password"` and `"not authorized"`, codes 4 and 5), the gateway does not reconnect: an error with the user name
  is written to the log, and the whole gateway (all its instances) stops with exit code 1. This happens both at the first connection and at
  a reconnection (for example, after the password has been changed at the broker). A wrong password can not be told from an unknown user, a lack of rights or prohibited anonymous
  access: the broker reports only the refusal code, and mosquitto answers with code 5 in all these cases. Other refusals of the broker and connection losses
  still lead to reconnection attempts.

- `mqtt_cafile`, `mqtt_capath` - a file with certificate authority (CA) certificates (PEM format) and a directory with such certificates (prepared with the c_rehash utility)
  used to verify the certificate of the broker (strings). If at least one of them is given, the gateway connects to the broker over TLS. By default they are not set, and the connection
  is not encrypted: the user name and the password are sent in clear text. The port does not depend on TLS: `mqtt_port` must be set to the TLS port of the broker (usually 8883).

  libmosquitto built with TLS support is required (for such a library ldd shows a dependency on libssl).

- `mqtt_certfile`, `mqtt_keyfile` - optional client certificate and its private key (PEM files) for a broker which requires a client certificate (strings).

  They are given only together. The key must have no password: an encrypted key will not load. Restrict the access rights to the key file.

- `mqtt_tls_version` - optional TLS protocol version (a string): for libmosquitto 1.4 it is `"tlsv1.2"`, `"tlsv1.1"` or `"tlsv1"`; the set of values depends on the version
  of the library. By default the version is chosen by the library (libmosquitto 1.4 - `"tlsv1.2"`). libmosquitto 1.4 does not negotiate the version with the broker: exactly the given one is used.

- `mqtt_tls_insecure` - 1 turns off the check of the broker name from `mqtt_host` against the name in its certificate; 0 or 1, the default is 0. The certificate itself (the signature
  of the certificate authority, the validity period) is verified in any case. Without this parameter `mqtt_host` must match the name in the certificate: for example,
  a connection by IP address to a broker whose certificate is issued for a domain name will fail. With this parameter any holder of a certificate
  of the same certificate authority can pose as the broker, so it should be used only with your own certificate authority; a warning is logged when the parameter is on.

- `mqtt_tls_retries` - the number of reconnections after a TLS error; a non-negative integer, the default is 10.

  The parameters `mqtt_certfile`, `mqtt_keyfile`, `mqtt_tls_version` and `mqtt_tls_insecure` without `mqtt_cafile` or `mqtt_capath` are a configuration error.

  At start it is checked that the given files and the directory are readable, and that the library supports TLS and the given version. Otherwise an error is logged,
  and the gateway instance with this configuration does not start.

  A TLS error at connection is either a handshake failure (the certificate of the broker is not accepted: it is issued by another certificate authority, is not valid at the current date
  or is issued for another name; the broker has not accepted the client certificate or the TLS version; the port is not a TLS port) or a failure to load the certificates or the key.

  libmosquitto 1.4 does not report the reason of a handshake failure, so a general error with the list of possible reasons is logged; for files which are not loaded
  the message of the library itself is logged. The exact reason is shown, for example, by the command `openssl s_client -connect <host>:<port> -CAfile <file>`.

  After a TLS error the gateway reconnects with the usual pauses from 1 to 10 seconds, but no more than `mqtt_tls_retries` times in a row: if the last attempt
  ends with a TLS error too, the whole gateway (all its instances) stops with exit code 1, as on an authorization refusal. The error count is reset
  when the broker has answered over TLS. Network errors (the broker is unavailable) are not counted and, as before, are retried without a limit. The first and the last errors
  are logged as errors, the intermediate ones - at DEBUG level only.

  The default gives from 75 to 100 seconds of attempts. On a controller without a real-time clock the certificate of the broker fails the validity period check
  until the time is synchronized: if the synchronization after boot takes longer, the value has to be increased. Very large values should be avoided:
  libmosquitto 1.4 loses memory on every failed handshake.

- `topic_base` - the base name of the mqtt topics created for each device; the default is `"/devices/owfs-"`

- `rescan_interval` - the interval of rescanning `base_path` for presence/appearance/disappearance of devices, in milliseconds; the default is 60000;
  it must be greater than 0, otherwise the configuration file does not load

### Parameters of a device and/or its template (an element of the `devices` array)

- `id` - the device identifier, a string or a regular expression; it is matched against the names of the directories which fit `scan_mask` in `base_path` (attention! unlike `scan_mask`, regular expression matching is used here!)

  The gateway tells a device name from a template by itself (see item 3 above). A dot is present in 1-wire identifiers, but in a regular expression it means "any character",
  so an id with one dot is taken for a name, and one with two or more - for a template. Hence two limitations: a name with several dots (for example, `"sensor.temp.1"`)
  is not taken for a name, and such a device is processed only when a scan finds it; a template with a single dot and no other constructs
  (for example, `"gpio."`) will be taken for a name, so write it explicitly: `"gpio[0-9]"`

- `descr` - a description of the device (or of a device class); it is published to mqtt in the `*/meta/name` subtopic of the device, the first % character in the description is replaced with the actual device identifier; by default it equals the device id

- `poll_interval` - the interval in milliseconds between the poll cycles of the controls listed in the `controls` parameter of the device; a number, the default is 15000

- `time_stamp` - whether to publish to mqtt the time of publication of control values; a number, the default is 1; the time is published to the `/controls/Time` subtopic of the device in the format `"%Y-%m-%d %H:%M:%S.%i %s"`

- `retries` - the number of attempts of each read, write and accessibility check of a control file; a number not less than 1 (otherwise the configuration file does not load), the default is 3.

  When all the attempts fail, one more access check tells a missing file from a read or write error; in both cases the device is deactivated

- `grace_cycles` - a working device is deactivated if scans have not found it more than `grace_cycles` times in a row; a number, the default is 2

- `persist` - 1: the device is considered "persistent" and is present in mqtt as soon as the gateway knows about it, even if it has never worked yet: with its meta topics and with errors
  in the `./meta/error` subtopics of its controls (see item 3 above); 0 (the default): the device appears in mqtt only at its first activation. After appearing
  in mqtt, devices with any `persist` value behave the same

- `mqtt_qos` - QoS (0, 1 or 2) of the device controls for which `mqtt_qos` is not set in any matching control template; the default is 0. The topics of the device itself
  (`./meta/name`, the meta subtopics of the controls, the time `/controls/Time`) are published with the highest QoS of its controls

- `mqtt_retain` - the retain flag (0 or 1) of the value publications of the device controls for which `mqtt_retain` is not set in any matching control template;
  the default is 1. The topics of the device itself, the control errors and the time are always published with retain

- `disabled` - 1 disables the device: when found by a scan, it is ignored (one log line at the first discovery), no operations are performed with it -
  the controls are neither set up nor checked, `init_val` is not written, nothing is published to mqtt and there are no subscriptions; errors in the description
  of its controls are not checked either. 0 or 1, the default is 0; like the other device parameters, it is inherited through templates, so a template
  can disable a group of devices, and a single device of the group can be enabled again with the value 0

Note that the final value of a parameter for a particular device results from applying all the matching device configuration sections in sequence. For example, if your configuration file describes only one device with the identifier `"29.090B0E000000"` and it has no `poll_interval` parameter at all, the device will be polled every 15000 msec (the default value of the parameter). And if the configuration file also has, before this device, templates with the identifier `".*"` and `poll_interval` 10000, and with the identifier `"29.*"` and `poll_interval` 5000, the device will be polled every 5000 msec (from the last matching template).

The same logic applies to the configuration of individual device controls.

### Parameters of a device control and/or its template (an element of the `controls` array)

- `name` - the control name (corresponds to the file name in the file system)

- `mqtt_name` - the control name in MQTT (if it is not set, the name of the device control is used). The final (after applying all the matching templates) MQTT names of the controls of one device must be different,
  and with `time_stamp` enabled the name Time is taken by the publication time; a device with coinciding names is not activated (a configuration error)

- `data_type` - the control type, it defines the operations the gateway can perform on it; possible values are `"int"`, `"float"`, `"text"` (the default is `"text"`)

- `mqtt_type` - the control type in MQTT (optional, the value is published to the `./meta/type` subtopic of the control)

- `mqtt_order` - the order of the control in the representation of the device in a user interface (optional, an integer, the value is published to the `./meta/order` subtopic of the control)

- `mqtt_units` - the units of the control values (optional, the value is published to the `./meta/units` subtopic of the control)

- `mqtt_max` - the maximum allowed value of the control (optional, the value is published to the `./meta/max` subtopic of the control)

- `mqtt_min` - the minimum allowed value of the control (optional, the value is published to the `./meta/min` subtopic of the control)

  The values of `mqtt_max` and `mqtt_min` are given as a number (including a fractional one) or a string and are published as text: a string - as it is, a number - in the shortest exact notation (85.5, not 85.500000)

- `mqtt_room` - the "room" where the device control is installed (optional, the value is published to the `./meta/room` subtopic of the control)

For a read-only control (`read` is not 0, `write` is 0) the `./meta/readonly` subtopic with the value 1 is published as well

- `mqtt_qos` - QoS (0, 1 or 2) of the publications of the control values and errors and of the subscription to its `./on` (optional; if it is not set in any matching control template,
  `mqtt_qos` of the device is used). The value of the control takes priority over the value of the device, whichever template each of them is set in

- `mqtt_retain` - the retain flag (0 or 1) of the control value publications (optional; if it is not set in any matching control template,
  `mqtt_retain` of the device is used); the priority is the same as for `mqtt_qos`

- `changes_only` - publish only changed values to mqtt if the parameter is not 0 (optional, the default is 1); the value is compared
  with the last successfully published one, after a reconnection to the broker all the values are published

- `read` - the control (in owfs) supports read operations if the parameter is not 0

- `write` - the control (in owfs) supports write operations if the parameter is not 0 (at least one of the `read`/`write` parameters must not be 0)

  The `read` and `write` parameters are mandatory: they have no defaults, but each of them may be set in any matching template. If at least one of them is not set for a control,
  the device is not activated (a configuration error; the log names the control and the missing parameter). The value is an integer, as a string (`"1"`) or a number (1), or a boolean (true/false).

  The value of `write` may also be a string `"level,<file>"`, `"edge,<file>"` or `"fall,<file>"` (intended for the int type): the control value is written not to its own file
  but to the given file of the same device; `"level"` writes the value itself to it, `"edge"` and `"fall"` give a pulse when the logical value of the control changes:
  `"0"` then `"1"` (`"edge"`) or `"1"` then `"0"` (`"fall"`). The previous value is the last published value of the control if the device values
  were published no earlier than `poll_interval` ago, otherwise the control is read anew. For a control without `read` the previous value is unknown: in the first case
  it is assumed to be 0 (the command `"0"` is ignored), in the second one any command gives a pulse. `init_val` is not written for such controls.

  The values are checked when the configuration file is loaded: with a wrong value (for example, `"yes"` or `"lvl,<file>"`) the file does not load.

- `read_fmt` - a format string (sscanf-style) to extract the control value from the owfs file (optional, the defaults: `%f` / `%d` / `%128[^\n\r ]` for the float / int / text data types respectively)

  No more than 255 bytes are read from an owfs file: a longer value is truncated, and a warning is logged.

- `publish_fmt` - a format string (sprintf-style) to send the control value to MQTT (optional, the defaults: `%.2f` / `%d` / `%s` for the float / int / text data types respectively)

- `receive_fmt` - a format string (sscanf-style) to extract the control value from an MQTT message (optional, the defaults: `%f` / `%d` / `%128[^\n\r ]` for the float / int / text data types respectively)

- `write_fmt` - a format string (sprintf-style) to write the control value to the OWFS file (optional, the defaults: `%.2f` / `%d` / `%s` for the float / int / text data types respectively)

  Each format string must contain exactly one conversion (`%%` does not count) matching the control type:

  - `int`: sscanf - d i o u x X, sprintf - d i o u x X c
  - `float`: sscanf and sprintf - a e f g (and the capitals A E F G)
  - `text`: sscanf - s or [character set], sprintf - s

  Length modifiers (h, l, L etc.), `'*'`, positional arguments (`%1$d`) and `%n` are not allowed; sprintf flags, width and precision are allowed. The length of a format string is not limited.

  The result of sprintf formatting (`publish_fmt`, `write_fmt`) is truncated without a warning: to 32 characters for the int and float types, to 128 for text.

  For the text type the sscanf conversion width can not exceed 128 (the size of a control value); if the width is not given, 128 is substituted (`%s` becomes `%128s`).

  A numeric value must be parsed by the format entirely: for example, with the format `"%fC"` the value `"21.5C"` is parsed, while `"21.5"` and `"21.5Cx"` are not.

  A device whose final configuration has a wrong format string is not activated (a configuration error).

- `update_delay` - the delay in milliseconds of a one-off poll of the device after a value received from mqtt has been written to a control (the default is 100)

- `init_val` - the value written to the control at every activation of a new or returned device (except for `"level"`/`"edge"`/`"fall"` controls);
  if it can not be written, the device is not activated.

  It is given as a string (a number without quotes is a configuration error) and is written as it is, without `write_fmt` and scaling coefficients; it is not written for a control without `write`.

- `mult`, `div`, `offset` - the scaling coefficients of the control value for the int and float types (ignored for text): the value read * mult / div + offset is published to MQTT,
  (the value received - offset) * div / mult is written to owfs. They are given as a string (`"13.2"`) or a number (13.2), the defaults are 1, 1 and 0 respectively.

  For the int type the coefficients must be integers, for float - decimals (the fractional part is separated by a dot); mult and div can not be 0. A device with a wrong coefficient is not activated (a configuration error).
