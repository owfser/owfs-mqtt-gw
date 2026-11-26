//
// owfs<->mqtt gateway/mapper/translator
// Basic data conversion and formatting structures for owfs/mqtt device controls
//
// Copyright (C) 2017-2026 MaxWolf c3887343fb6df047a5e2a5abaf05bbe59c3d697c2aacf59c6fac616b294d3cbb
// SPDX-License-Identifier: GPL-3.0-or-later
// see https://www.gnu.org/licenses/ for license terms
//
#pragma once
#include <string>
using namespace std;

#include <string.h>
#include <stdio.h>
#include <string>
#include <type_traits>

#include "common_defs.h"

class ControlCvt {
public:
	enum DataType { CDT_UNDEFINED = 0, CDT_INT = 1, CDT_TEXT = 2, CDT_FLOAT = 3 };
	enum SeparateWriteControl { SWC_NONE = 0, SWC_LEVEL = 1, SWC_EDGE = 2, SWC_FALL = 3 };

	ControlCvt(DataType t, const char *fmtRead, const char *fmtPubl, const char *fmtRecv, const char *fmtWrite) {
		m_type = t;
		m_fmtRead = fmtRead ? fmtRead : "";
		m_fmtPubl = fmtPubl ? fmtPubl : "";
		m_fmtRecv = fmtRecv ? fmtRecv : "";
		m_fmtWrite = fmtWrite ? fmtWrite : "";
	}
	ControlCvt(DataType t, const string& fmtRead, const string& fmtPubl, const string& fmtRecv, const string& fmtWrite) :
		ControlCvt(t, fmtRead.c_str(), fmtPubl.c_str(), fmtRecv.c_str(), fmtWrite.c_str()) {
	}
	virtual ~ControlCvt() { };

	DataType Type() const { return m_type; }

	// description of the first invalid format of the control ("" if all of them are valid): formats are used
	// by sscanf/snprintf with the value of the control, so they are checked once they are known (see CheckFmt)
	const string &FormatError() const { return m_fmtErr; }

	//
	// Check of a printf (scan == false) or sscanf (scan == true) format: it has to have exactly one conversion ("%%" is
	// not a conversion), the one of convs, without '*', length modifiers and positional arguments; %n is not allowed
	// unless it is in convs. Returns the error description, "" for a valid format; widthPos is the position of the width
	// of the conversion, width is its value (-1 when it is not specified)
	//
	static string ParseFmt(const string &fmt, bool scan, const char *convs, size_t &widthPos, int &width);

	virtual bool SetFromRead(const char *val) = 0;
	virtual bool SetFromReceive(const char *val) = 0;
	virtual const char* GetToWrite() = 0;
	virtual const char* GetToPublish() = 0;

#if !defined(DEBUG_BUILD)
protected:
#endif
	// format check with the format name in the error description
	static string CheckFmt(const char *name, const string &fmt, bool scan, const char *convs) {
		size_t widthPos;
		int width;
		string err = ParseFmt(fmt, scan, convs, widthPos, width);
		return err.empty() ? err : string(name) + " [" + fmt + "]: " + err;
	}
	// the first error of the format checks is kept
	void AddFmtError(const string &err) {
		if (m_fmtErr.empty()) {
			m_fmtErr = err;
		}
	}

	string m_fmtRead;
	string m_fmtPubl;
	string m_fmtRecv;
	string m_fmtWrite;
	string m_fmtErr;
	friend class DrvConfig;
#if !defined(DEBUG_BUILD)
private:
#endif
	DataType m_type;

};


#define MAX_TEXT_TXT_LEN 128
class ControlCvtText : public ControlCvt {
public:
	ControlCvtText(const char *fmtRead, const char *fmtPubl, const char *fmtRecv, const char *fmtWrite) :
		ControlCvt(CDT_TEXT, ((fmtRead!=NULL)&&(*fmtRead!='\0'))?fmtRead:"%" ___n2t(MAX_TEXT_TXT_LEN) "[^\r\n ]", ((fmtPubl!=NULL)&&(*fmtPubl!='\0'))?fmtPubl:"%s",
				((fmtRecv!=NULL)&&(*fmtRecv!='\0'))?fmtRecv:"%" ___n2t(MAX_TEXT_TXT_LEN) "[^\r\n ]", ((fmtWrite!=NULL)&&(*fmtWrite!='\0'))?fmtWrite:"%s") {
		AddFmtError(CheckScanFmt("read_fmt", m_fmtRead));
		AddFmtError(CheckFmt("publish_fmt", m_fmtPubl, false, "s"));
		AddFmtError(CheckScanFmt("receive_fmt", m_fmtRecv));
		AddFmtError(CheckFmt("write_fmt", m_fmtWrite, false, "s"));
		memset(m_valTxt, 0, sizeof(m_valTxt));
		strcpy(m_valTxt, "-0"); // watchdog
	}

	ControlCvtText(const string &fmtRead, const string &fmtPubl, const string &fmtRecv, const string &fmtWrite) :
		ControlCvtText(fmtRead.c_str(), fmtPubl.c_str(), fmtRecv.c_str(), fmtWrite.c_str())
	{
	}

	virtual bool SetFromRead(const char *val) {
		int n;
		char tmpv[MAX_TEXT_TXT_LEN + 1];
		tmpv[0] = '\0'; // nothing is stored if the conversion fails
		n = sscanf(val, m_fmtRead.c_str(), tmpv);
		DBGLOG(LOG_DEBUG, "SetFromRead sscanf [%s]/[%s]=>[%s]/[%d]", m_fmtRead.c_str(), val, tmpv, n);
		if (1 == n) {
			strncpy(m_valTxt, tmpv, sizeof(m_valTxt) - 1);
			return true;
		}
		return false;
	}

	virtual bool SetFromReceive(const char *val) {
		int n;
		char tmpv[MAX_TEXT_TXT_LEN + 1];
		tmpv[0] = '\0'; // nothing is stored if the conversion fails
		n = sscanf(val, m_fmtRecv.c_str(), tmpv);
		DBGLOG(LOG_DEBUG, "SetFromReceive sscanf [%s]/[%s]=>[%s]/[%d]", m_fmtRecv.c_str(), val, tmpv, n);
		if (1 == n) {
			strncpy(m_valTxt, tmpv, sizeof(m_valTxt) - 1);
			return true;
		}
		return false;
	}

	virtual const char* GetToWrite() {
		snprintf(m_valTxtOut, SNPRLEN(m_valTxtOut), m_fmtWrite.c_str(), m_valTxt);
		DBGLOG(LOG_DEBUG, "GetToWrite converted [%s]=>[%s]/[%s]", m_valTxt, m_valTxtOut, m_fmtWrite.c_str());
		return m_valTxtOut;
	}

	virtual const char* GetToPublish() {
		snprintf(m_valTxtOut, SNPRLEN(m_valTxtOut), m_fmtPubl.c_str(), m_valTxt);
		DBGLOG(LOG_DEBUG, "GetToPublish converted [%s]=>[%s]/[%s]", m_valTxt, m_valTxtOut, m_fmtPubl.c_str());
		return m_valTxtOut;
	}

#if !defined(DEBUG_BUILD)
private:
#endif
	//
	// sscanf format of a text value: a string conversion stores up to MAX_TEXT_TXT_LEN chars. A conversion without width
	// gets this width ("%s" becomes "%128s"), a bigger width is an error
	//
	static string CheckScanFmt(const char *name, string &fmt) {
		size_t widthPos;
		int width;
		string err = ParseFmt(fmt, true, "s[", widthPos, width);
		if (err.empty()) {
			if (width < 0) {
				fmt.insert(widthPos, ___n2t(MAX_TEXT_TXT_LEN));
			} else if ((width == 0) || (width > MAX_TEXT_TXT_LEN)) {
				err = "width " + to_string(width) + " is out of 1.." ___n2t(MAX_TEXT_TXT_LEN);
			}
		}
		return err.empty() ? err : string(name) + " [" + fmt + "]: " + err;
	}

	char m_valTxt[MAX_TEXT_TXT_LEN + 1];
	char m_valTxtOut[MAX_TEXT_TXT_LEN + 1];
};

#define MAX_NUM_TXT_LEN 32
template <typename T, ControlCvt::DataType t, const char getFmt[], const char putFmt[], const char scaleFmt[]> class ControlCvtNum : public ControlCvt {
public:
	ControlCvtNum(const char *fmtRead, const char *fmtPubl, const char *fmtRecv, const char *fmtWrite) :
		ControlCvt(t, ((fmtRead!=NULL)&&(*fmtRead!='\0'))?fmtRead:getFmt, ((fmtPubl!=NULL)&&(*fmtPubl!='\0'))?fmtPubl:putFmt,
				((fmtRecv!=NULL)&&(*fmtRecv!='\0'))?fmtRecv:getFmt, ((fmtWrite!=NULL)&&(*fmtWrite!='\0'))?fmtWrite:putFmt) {
		// conversions of the value: int* / float* for sscanf, int / double for snprintf
		const char *scanConvs = std::is_same<T, int>::value ? "diouxX" : "aAeEfFgG";
		const char *printConvs = std::is_same<T, int>::value ? "diouxXc" : "aAeEfFgG";
		AddFmtError(CheckFmt("read_fmt", m_fmtRead, true, scanConvs));
		AddFmtError(CheckFmt("publish_fmt", m_fmtPubl, false, printConvs));
		AddFmtError(CheckFmt("receive_fmt", m_fmtRecv, true, scanConvs));
		AddFmtError(CheckFmt("write_fmt", m_fmtWrite, false, printConvs));
		// the length of the parsed part: the whole value has to be parsed
		m_fmtRead += "%n";
		m_fmtRecv += "%n";
		m_val = 0;
		memset(m_valTxt, 0, sizeof(m_valTxt));
		strcpy(m_valTxt, "-0"); // watchdog
		m_transform = false;
		m_mult = 1;
		m_div = 1;
		m_offs = 0;
	}

	ControlCvtNum(const string &fmtRead, const string &fmtPubl, const string &fmtRecv, const string &fmtWrite) :
		ControlCvtNum(fmtRead.c_str(), fmtPubl.c_str(), fmtRecv.c_str(), fmtWrite.c_str()) {
	}


	virtual bool SetFromRead(const char *val) {
		int n;
		T v = 0;
		int l = 0;
		n = sscanf(val, m_fmtRead.c_str(), &v, &l);
#ifdef DEBUG_BUILD
		if (std::is_same<T, int>::value)
			DBGLOG(LOG_DEBUG, "SetFromRead sscanf [%s]/[%s]=>[%d]/[%d]/[%d]", m_fmtRead.c_str(), val, v, l, n);
		if (std::is_same<T, float>::value)
			DBGLOG(LOG_DEBUG, "SetFromRead sscanf [%s]/[%s]=>[%f]/[%d]/[%d]", m_fmtRead.c_str(), val, v, l, n);
#endif
		if ((1 == n) && (strlen(val) == (size_t)l)) {
			m_val = v;
			return true;
		}
		return false;
	}

	virtual bool SetFromReceive(const char *val) {
		int n;
		T v = 0;
		int l = 0;
		n = sscanf(val, m_fmtRecv.c_str(), &v, &l);
#ifdef DEBUG_BUILD
		if (std::is_same<T, int>::value)
			DBGLOG(LOG_DEBUG, "SetFromReceive sscanf [%s]/[%s]=>[%d]/[%d]/[%d]", m_fmtRecv.c_str(), val, v, l, n);
		if (std::is_same<T, float>::value)
			DBGLOG(LOG_DEBUG, "SetFromReceive sscanf [%s]/[%s]=>[%f]/[%d]/[%d]", m_fmtRecv.c_str(), val, v, l, n);
#endif
		if ((1 == n) && (strlen(val) == (size_t)l)) {
			m_val = v;
			return true;
		}
		return false;
	}

	virtual const char* GetToWrite() {
	  T v = m_val;
		if (m_transform) {
			v = (((v - m_offs) * m_div) / m_mult);
		}
		snprintf(m_valTxt, SNPRLEN(m_valTxt), m_fmtWrite.c_str(), v);
#ifdef DEBUG_BUILD
		if (std::is_same<T, int>::value)
			DBGLOG(LOG_DEBUG, "GetToWrite converted [%d]=>[%s]/[%s]", m_val, m_valTxt, m_fmtWrite.c_str());
		if (std::is_same<T, float>::value)
			DBGLOG(LOG_DEBUG, "GetToWrite converted [%f]=>[%s]/[%s]", m_val, m_valTxt, m_fmtWrite.c_str());
#endif
		return m_valTxt;
	}

	virtual const char* GetToPublish() {
	  T v = m_val;
		if (m_transform) {
			v = ((v * m_mult) / m_div) + m_offs;
		}
		snprintf(m_valTxt, SNPRLEN(m_valTxt), m_fmtPubl.c_str(), v);
#ifdef DEBUG_BUILD
		if (std::is_same<T, int>::value)
			DBGLOG(LOG_DEBUG, "GetToPublish converted [%d]=>[%s]/[%s]", m_val, m_valTxt, m_fmtPubl.c_str());
		if (std::is_same<T, float>::value)
			DBGLOG(LOG_DEBUG, "GetToPublish converted [%f]=>[%s]/[%s]", m_val, m_valTxt, m_fmtPubl.c_str());
#endif
		return m_valTxt;
	}

	// parse the whole string as a single T value; an empty string leaves val untouched
	static bool ParseScale(const char *s, T &val) {
		if (!s || !*s) {
			return true;
		}
		T v = 0;
		int l = 0;
		if ((1 != sscanf(s, scaleFmt, &v, &l)) || (strlen(s) != (size_t)l)) {
			return false;
		}
		val = v;
		return true;
	}

	//
	// Set value scaling: published = read * mult / div + offs, written = (received - offs) * div / mult
	// An empty string keeps the neutral value (mult=1, div=1, offs=0)
	// returns false and keeps the current scaling if a value is malformed or mult/div is zero
	//
	bool SetScaling(const char *mult, const char *div, const char *offs) {
	  T m = 1, d = 1, o = 0;
	    DBGLOG(LOG_DEBUG, "Set transform for type %d: mult=[%s], div=[%s], offs=[%s]", m_type, mult, div, offs);
		if (!ParseScale(mult, m) || (0 == m)) { // write transform divides by mult
			return false;
		}
		if (!ParseScale(div, d) || (0 == d)) {
			return false;
		}
		if (!ParseScale(offs, o)) {
			return false;
		}
		m_mult = m;
		m_div = d;
		m_offs = o;
		m_transform = (1 != m) || (1 != d) || (0 != o);
		return true;
	}

#if !defined(DEBUG_BUILD)
protected:
#endif
	T m_val;
	char m_valTxt[MAX_NUM_TXT_LEN + 1];
	bool m_transform;
	T m_mult;
	T m_div;
	T m_offs;

	friend class DrvConfig;

};


// a little trick to instantiate template class with const char * param
extern const char getFmtI[];
extern const char putFmtI[];
extern const char scaleFmtI[];
typedef class ControlCvtNum<int, ControlCvt::CDT_INT, getFmtI, putFmtI, scaleFmtI> ControlCvtInt;


extern const char getFmtF[];
extern const char putFmtF[];
extern const char scaleFmtF[];
typedef class ControlCvtNum<float, ControlCvt::CDT_FLOAT, getFmtF, putFmtF, scaleFmtF> ControlCvtFloat;

