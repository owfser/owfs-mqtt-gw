#
# owfs<->mqtt gateway/mapper/translator
#
# Copyright (C) 2017-2026 MaxWolf c3887343fb6df047a5e2a5abaf05bbe59c3d697c2aacf59c6fac616b294d3cbb
# SPDX-License-Identifier: GPL-3.0-or-later
# see https://www.gnu.org/licenses/ for license terms
#
# cross-tools definitions
#
ifeq ($(DEB_TARGET_ARCH),armel)
CROSS_COMPILE=arm-linux-gnueabi-
endif

CXX=$(CROSS_COMPILE)g++
CXX_PATH := $(shell which $(CROSS_COMPILE)g++-4.7)

CC=$(CROSS_COMPILE)gcc
CC_PATH := $(shell which $(CROSS_COMPILE)gcc-4.7)

ifneq ($(CXX_PATH),)
	CXX=$(CROSS_COMPILE)g++-4.7
endif

ifneq ($(CC_PATH),)
	CC=$(CROSS_COMPILE)gcc-4.7
endif

ifeq ($(OSTYPE),cygwin)
    NAME_SUFFIX=.exe
else
	NAME_SUFFIX=
endif

#
# build debug variant (specific compile options + more heavy logging points)
#
ifneq ($(BUILD_DEBUG),)
	CUSTOM_CFLAGS=-DDEBUG_BUILD -g -O0 -fno-omit-frame-pointer
	CUSTOM_LDFLAGS=-g -O0
else
	CUSTOM_CFLAGS=-O3 -Os
	CUSTOM_LDFLAGS=-O3 -Os
endif

#
# build standalone test system
#
ifneq ($(BUILD_TEST),)
	LIBS=-pthread -ldl -ljsoncpp
	TEST_CFLAGS=-DTEST_BUILD -DDEBUG_BUILD -g
	TEST_LDFLAGS=-DTEST_BUILD -DDEBUG_BUILD -g
	NAME_PREF=tst-
	MAIN_OBJ=test.o
else
	LIBS=-pthread -ldl -lmosquittopp -lmosquitto -ljsoncpp
	MAIN_OBJ=owfs_mqtt_gw.o mqtt_client.o
endif



CFLAGS=-Wall -std=c++11 -pthread -I. -D_GNU_SOURCE -D_DEFAULT_SOURCE -D_BSD_SOURCE $(INCLUDES) $(CUSTOM_CFLAGS) $(TEST_CFLAGS)
LDFLAGS= $(CUSTOM_LDFLAGS) $(TEST_LDFLAGS) $(LIBS)

OWFS_BIN=$(NAME_PREF)owfs-mqtt-gw$(NAME_SUFFIX)

.PHONY: all clean

all : $(OWFS_BIN)

# W1
HDRS=\
common_defs.h \
control_cvt.h \
dev_config.h \
event_handling.h \
file_logger.h \
owfs_drv.h \
owfs_drv_fs.h \
owfs_drv_ownet.h \
owfs_drv_cfg.h \
mqtt_client.h \
mqtt_iface.h



OBJS=\
$(MAIN_OBJ) \
control_cvt.o \
owfs_drv.o \
owfs_drv_fs.o \
owfs_drv_ownet.o \
owfs_drv_cfg.o \
mqtt_iface.o \
file_logger.o


$(OBJS): %.o: %.cpp $(HDRS)
	@echo Compiling $<
	${CXX} -c $< -o $@ ${CFLAGS}

$(OWFS_BIN) : $(OBJS)
	${CXX} $^ ${LDFLAGS} -o $@


run_test: $(OWFS_BIN) owfstestout_good.dat
ifneq ($(BUILD_TEST),)
	@./$(OWFS_BIN)
	@awk -f TstLogCmp.awk owfstestout_good.dat owfstestout.log  || echo Test finished with errors!!!
else
	@echo Start make with BUILD_TEST=1
endif

clean :
	-rm -f $(OBJS) $(OWFS_BIN) *.log



install: all
ifeq ($(BUILD_TEST),)
	install -d $(DESTDIR)
	install -d $(DESTDIR)/etc
	install -d $(DESTDIR)/usr/bin
	install -d $(DESTDIR)/usr/lib

	install -m 0755  $(OWFS_BIN) $(DESTDIR)/usr/bin/$(OWFS_BIN)
endif
