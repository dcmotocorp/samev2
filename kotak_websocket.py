"""
Kotak Neo - HSWebSocket Binary Protocol (extracted from official SDK)
Handles the binary websocket protocol for market data feed.
"""

import datetime
import json
import ssl
import threading
import websocket
import numpy as np

# ─── Constants ───────────────────────────────────────────────────────────────────

WEBSOCKET_URL = "wss://mlhsm.kotaksecurities.com"

TRASH_VAL = -2147483648

FieldTypes = {'FLOAT32': 1, 'LONG': 2, 'DATE': 3, 'STRING': 4}

STRING_INDEX = {'NAME': 51, 'SYMBOL': 52, 'EXCHG': 53, 'TSYMBOL': 54}
SCRIP_INDEX = {'VOLUME': 4, 'LTP': 5, 'CLOSE': 21, 'VWAP': 13,
               'MULTIPLIER': 23, 'PRECISION': 24, 'CHANGE': 25, 'PERCHANGE': 26, 'TURNOVER': 27}
INDEX_INDEX = {'LTP': 2, 'CLOSE': 3, 'CHANGE': 10, 'PERCHANGE': 11, 'MULTIPLIER': 8, 'PRECISION': 9}
DEPTH_INDEX = {'MULTIPLIER': 32, 'PRECISION': 33}

BinRespTypes = {
    'CONNECTION_TYPE': 1, 'THROTTLING_TYPE': 2, 'ACK_TYPE': 3,
    'SUBSCRIBE_TYPE': 4, 'UNSUBSCRIBE_TYPE': 5, 'DATA_TYPE': 6,
    'CHPAUSE_TYPE': 7, 'CHRESUME_TYPE': 8, 'SNAPSHOT': 9, 'OPC_SUBSCRIBE': 10
}
BinRespStat = {'OK': 'K', 'NOT_OK': 'N'}
ResponseTypes = {'SNAP': 83, 'UPDATE': 85}
STAT = {'OK': 'Ok', 'NOT_OK': 'NotOk'}
RespTypeValues = {'CONN': 'cn', 'SUBS': 'sub', 'UNSUBS': 'unsub', 'SNAP': 'snap'}
RespCodes = {'SUCCESS': 200, 'CONNECTION_FAILED': 11001, 'SUBSCRIPTION_FAILED': 11011}

TopicTypes = {'SCRIP': 'sf', 'INDEX': 'if', 'DEPTH': 'dp'}
SCRIP_PREFIX = 'sf'
INDEX_PREFIX = 'if'

ReqTypeValues = {
    'CONNECTION': 'cn', 'SCRIP_SUBS': 'mws', 'SCRIP_UNSUBS': 'mwu',
    'INDEX_SUBS': 'ifs', 'INDEX_UNSUBS': 'ifu', 'DEPTH_SUBS': 'dps',
    'DEPTH_UNSUBS': 'dpu', 'SNAP_MW': 'mwsp', 'SNAP_DP': 'dpsp', 'SNAP_IF': 'ifsp',
}

stock_key_mapping = {
    'ltt': 'last_traded_time', 'v': 'volume', 'ltp': 'last_traded_price',
    'ltq': 'last_traded_quantity', 'tbq': 'total_buy_quantity', 'tsq': 'total_sell_quantity',
    'bp': 'buy_price', 'sp': 'sell_price', 'bq': 'buy_quantity', 'sq': 'sell_quantity',
    'ap': 'average_price', 'oi': 'open_interest', 'lo': 'low', 'h': 'high',
    'lcl': 'lower_circuit_limit', 'ucl': 'upper_circuit_limit',
    'yh': '52week_high', 'yl': '52week_low', 'op': 'open', 'c': 'close',
    'mul': 'multiplier', 'prec': 'precision', 'cng': 'change', 'nc': 'net_change_percentage',
    'to': 'total_traded_value', 'tk': 'instrument_token', 'e': 'exchange_segment',
    'ts': 'trading_symbol', 'request_type': 'request_type'
}

index_key_mapping = {
    'iv': 'last_traded_price', 'ic': 'prev_day_close', 'tvalue': 'timestamp',
    'highPrice': 'high_price', 'lowPrice': 'low_price', 'openingPrice': 'open',
    'mul': 'multiplier', 'prec': 'precision', 'cng': 'change',
    'nc': 'net_change_percentage', 'tk': 'instrument_token', 'e': 'exchange_segment'
}


# ─── Data type helpers ───────────────────────────────────────────────────────────

def DataType(c, d):
    return {"name": c, "type": d}


def leadingZero(a):
    return "0" + str(a) if a < 10 else str(a)


def getFormatDate(a):
    date = datetime.datetime.fromtimestamp(a)
    return "{}/{}/{} {}:{}:{}".format(
        leadingZero(date.day), leadingZero(date.month), date.year,
        leadingZero(date.hour), leadingZero(date.minute), leadingZero(date.second))


def buf2long(a):
    b = bytearray(a)
    val = 0
    leng = len(b)
    for i in range(leng):
        j = leng - 1 - i
        val += b[j] << (i * 8)
    return val if val < 2 ** 31 else val - 2 ** 32


def buf2string(a):
    return ''.join(map(chr, np.frombuffer(a, dtype=np.uint8)))


# ─── Mappings ────────────────────────────────────────────────────────────────────

INDEX_MAPPING = [None] * 55
INDEX_MAPPING[0] = DataType("ftm0", FieldTypes["DATE"])
INDEX_MAPPING[1] = DataType("dtm1", FieldTypes["DATE"])
INDEX_MAPPING[INDEX_INDEX["LTP"]] = DataType("iv", FieldTypes["FLOAT32"])
INDEX_MAPPING[INDEX_INDEX["CLOSE"]] = DataType("ic", FieldTypes["FLOAT32"])
INDEX_MAPPING[4] = DataType("tvalue", FieldTypes["DATE"])
INDEX_MAPPING[5] = DataType("highPrice", FieldTypes["FLOAT32"])
INDEX_MAPPING[6] = DataType("lowPrice", FieldTypes["FLOAT32"])
INDEX_MAPPING[7] = DataType("openingPrice", FieldTypes["FLOAT32"])
INDEX_MAPPING.append(DataType("mul", FieldTypes["LONG"]))
INDEX_MAPPING[INDEX_INDEX["PRECISION"]] = DataType("prec", FieldTypes["LONG"])
INDEX_MAPPING[INDEX_INDEX["CHANGE"]] = DataType("cng", FieldTypes["FLOAT32"])
INDEX_MAPPING[INDEX_INDEX["PERCHANGE"]] = DataType("nc", FieldTypes["STRING"])
INDEX_MAPPING[STRING_INDEX["NAME"]] = DataType("name", FieldTypes["STRING"])
INDEX_MAPPING[STRING_INDEX["SYMBOL"]] = DataType("tk", FieldTypes["STRING"])
INDEX_MAPPING[STRING_INDEX["EXCHG"]] = DataType("e", FieldTypes["STRING"])
INDEX_MAPPING[STRING_INDEX["TSYMBOL"]] = DataType("ts", FieldTypes["STRING"])

SCRIP_MAPPING = [None] * 100
SCRIP_MAPPING[0] = DataType("ftm0", FieldTypes["DATE"])
SCRIP_MAPPING[1] = DataType("dtm1", FieldTypes["DATE"])
SCRIP_MAPPING[2] = DataType("fdtm", FieldTypes["DATE"])
SCRIP_MAPPING[3] = DataType("ltt", FieldTypes["DATE"])
SCRIP_MAPPING[SCRIP_INDEX["VOLUME"]] = DataType("v", FieldTypes["LONG"])
SCRIP_MAPPING[SCRIP_INDEX["LTP"]] = DataType("ltp", FieldTypes["FLOAT32"])
SCRIP_MAPPING[6] = DataType("ltq", FieldTypes["LONG"])
SCRIP_MAPPING[7] = DataType("tbq", FieldTypes["LONG"])
SCRIP_MAPPING[8] = DataType("tsq", FieldTypes["LONG"])
SCRIP_MAPPING[9] = DataType("bp", FieldTypes["FLOAT32"])
SCRIP_MAPPING[10] = DataType("sp", FieldTypes["FLOAT32"])
SCRIP_MAPPING[11] = DataType("bq", FieldTypes["LONG"])
SCRIP_MAPPING[12] = DataType("bs", FieldTypes["LONG"])
SCRIP_MAPPING[SCRIP_INDEX["VWAP"]] = DataType("ap", FieldTypes["FLOAT32"])
SCRIP_MAPPING[14] = DataType("lo", FieldTypes["FLOAT32"])
SCRIP_MAPPING[15] = DataType("h", FieldTypes["FLOAT32"])
SCRIP_MAPPING[16] = DataType("lcl", FieldTypes["FLOAT32"])
SCRIP_MAPPING[17] = DataType("ucl", FieldTypes["FLOAT32"])
SCRIP_MAPPING[18] = DataType("yh", FieldTypes["FLOAT32"])
SCRIP_MAPPING[19] = DataType("yl", FieldTypes["FLOAT32"])
SCRIP_MAPPING[20] = DataType("op", FieldTypes["FLOAT32"])
SCRIP_MAPPING[SCRIP_INDEX["CLOSE"]] = DataType("c", FieldTypes["FLOAT32"])
SCRIP_MAPPING[22] = DataType("oi", FieldTypes["LONG"])
SCRIP_MAPPING[SCRIP_INDEX["MULTIPLIER"]] = DataType("mul", FieldTypes["LONG"])
SCRIP_MAPPING[SCRIP_INDEX["PRECISION"]] = DataType("prec", FieldTypes["LONG"])
SCRIP_MAPPING[SCRIP_INDEX["CHANGE"]] = DataType("cng", FieldTypes["FLOAT32"])
SCRIP_MAPPING[SCRIP_INDEX["PERCHANGE"]] = DataType("nc", FieldTypes["STRING"])
SCRIP_MAPPING[SCRIP_INDEX["TURNOVER"]] = DataType("to", FieldTypes["FLOAT32"])
SCRIP_MAPPING[STRING_INDEX["NAME"]] = DataType("name", FieldTypes["STRING"])
SCRIP_MAPPING[STRING_INDEX["SYMBOL"]] = DataType("tk", FieldTypes["STRING"])
SCRIP_MAPPING[STRING_INDEX["EXCHG"]] = DataType("e", FieldTypes["STRING"])
SCRIP_MAPPING[STRING_INDEX["TSYMBOL"]] = DataType("ts", FieldTypes["STRING"])


# ─── TopicData classes ───────────────────────────────────────────────────────────

class TopicData:
    def __init__(self, feed_type):
        self.feedType = feed_type
        self.exchange = None
        self.symbol = None
        self.tSymbol = None
        self.multiplier = 1
        self.precision = 2
        self.precisionValue = 100
        self.fieldDataArray = [None] * 100
        self.updatedFieldsArray = [None] * 100
        self.fieldDataArray[STRING_INDEX["NAME"]] = feed_type

    def getKey(self):
        return f"{self.exchange}|{self.symbol}"

    def setLongValues(self, index_val, value):
        if self.fieldDataArray[index_val] != value and value != TRASH_VAL:
            self.fieldDataArray[index_val] = value
            self.updatedFieldsArray[index_val] = True

    def prepareCommonData(self):
        self.updatedFieldsArray[STRING_INDEX["NAME"]] = True
        self.updatedFieldsArray[STRING_INDEX["EXCHG"]] = True
        self.updatedFieldsArray[STRING_INDEX["SYMBOL"]] = True

    def setStringValues(self, e, d):
        if e == STRING_INDEX["SYMBOL"]:
            self.symbol = d
            self.fieldDataArray[STRING_INDEX["SYMBOL"]] = d
        elif e == STRING_INDEX["EXCHG"]:
            self.exchange = d
            self.fieldDataArray[STRING_INDEX["EXCHG"]] = d
        elif e == STRING_INDEX["TSYMBOL"]:
            self.tSymbol = d
            self.fieldDataArray[STRING_INDEX["TSYMBOL"]] = d
            self.updatedFieldsArray[STRING_INDEX["TSYMBOL"]] = True


class ScripTopicData(TopicData):
    def __init__(self):
        super().__init__(TopicTypes["SCRIP"])
        self.precision = None
        self.precisionValue = None
        self.multiplier = None

    def setMultiplierAndPrec(self):
        if self.updatedFieldsArray[SCRIP_INDEX["PRECISION"]]:
            self.precision = self.fieldDataArray[SCRIP_INDEX["PRECISION"]]
            self.precisionValue = pow(10, self.precision)
        if self.updatedFieldsArray[SCRIP_INDEX["MULTIPLIER"]]:
            self.multiplier = self.fieldDataArray[SCRIP_INDEX["MULTIPLIER"]]

    def prepareData(self, type=None):
        self.prepareCommonData()
        precisionFormat = "{:." + str(self.precision) + "f}"
        if self.updatedFieldsArray[SCRIP_INDEX["LTP"]] or self.updatedFieldsArray[SCRIP_INDEX["CLOSE"]]:
            ltp = self.fieldDataArray[SCRIP_INDEX["LTP"]]
            close = self.fieldDataArray[SCRIP_INDEX["CLOSE"]]
            if ltp is not None and close is not None:
                change = ltp - close
                self.fieldDataArray[SCRIP_INDEX["CHANGE"]] = change
                self.updatedFieldsArray[SCRIP_INDEX["CHANGE"]] = True
                self.fieldDataArray[SCRIP_INDEX["PERCHANGE"]] = precisionFormat.format((change / close * 100)) if close != 0 else "0.00"
                self.updatedFieldsArray[SCRIP_INDEX["PERCHANGE"]] = True
        jsonRes = {}
        for index in range(len(SCRIP_MAPPING)):
            dataType = SCRIP_MAPPING[index]
            val = self.fieldDataArray[index]
            if self.updatedFieldsArray[index] and val is not None and dataType:
                if dataType["type"] == FieldTypes["FLOAT32"]:
                    val = precisionFormat.format(val / (self.multiplier * self.precisionValue))
                elif dataType["type"] == FieldTypes["DATE"]:
                    val = getFormatDate(val)
                jsonRes[dataType["name"]] = str(val)
        self.updatedFieldsArray = [None] * 100
        if type is not None:
            jsonRes["request_type"] = type
        return jsonRes


class IndexTopicData(TopicData):
    def __init__(self):
        super().__init__(TopicTypes["INDEX"])
        self.updatedFieldsArray = [None] * 100
        self.multiplier = None
        self.precision = None
        self.precisionValue = None

    def setMultiplierAndPrec(self):
        if self.updatedFieldsArray[INDEX_INDEX["PRECISION"]]:
            self.precision = self.fieldDataArray[INDEX_INDEX["PRECISION"]]
            self.precisionValue = 10 ** self.precision
        if self.updatedFieldsArray[INDEX_INDEX["MULTIPLIER"]]:
            self.multiplier = self.fieldDataArray[INDEX_INDEX["MULTIPLIER"]]

    def prepareData(self, type=None):
        self.prepareCommonData()
        if self.updatedFieldsArray[INDEX_INDEX["LTP"]] or self.updatedFieldsArray[INDEX_INDEX["CLOSE"]]:
            ltp = self.fieldDataArray[INDEX_INDEX["LTP"]]
            close = self.fieldDataArray[INDEX_INDEX["CLOSE"]]
            if ltp is not None and close is not None:
                change = ltp - close
                self.fieldDataArray[INDEX_INDEX["CHANGE"]] = change
                self.updatedFieldsArray[INDEX_INDEX["CHANGE"]] = True
                per_change = round(change / close * 100, self.precision) if close != 0 else 0
                self.fieldDataArray[INDEX_INDEX["PERCHANGE"]] = per_change
                self.updatedFieldsArray[INDEX_INDEX["PERCHANGE"]] = True
        json_res = {}
        for index in range(len(INDEX_MAPPING)):
            data_type = INDEX_MAPPING[index]
            val = self.fieldDataArray[index]
            if self.updatedFieldsArray[index] and val is not None and data_type is not None:
                if data_type["type"] == FieldTypes["FLOAT32"]:
                    val = round(val / (self.multiplier * self.precisionValue), self.precision)
                elif data_type["type"] == FieldTypes["DATE"]:
                    val = getFormatDate(val)
                json_res[data_type["name"]] = str(val)
        self.updatedFieldsArray = [None] * 100
        if type is not None:
            json_res["request_type"] = type
        return json_res


# ─── ByteData & binary protocol ─────────────────────────────────────────────────

class ByteData:
    def __init__(self, c):
        self.pos = 0
        self.bytes = [0] * c
        self.startOfMsg = 0

    def markStartOfMsg(self):
        self.startOfMsg = self.pos
        self.pos += 2

    def markEndOfMsg(self):
        length = self.pos - self.startOfMsg - 2
        self.bytes[0] = (length >> 8) & 255
        self.bytes[1] = length & 255

    def getBytes(self):
        return self.bytes

    def appendByte(self, d):
        self.bytes[self.pos] = d
        self.pos += 1

    def appendShort(self, d):
        self.bytes[self.pos] = (d >> 8) & 255
        self.pos += 1
        self.bytes[self.pos] = d & 255
        self.pos += 1

    def appendInt(self, d):
        self.bytes[self.pos] = (d >> 24) & 255
        self.pos += 1
        self.bytes[self.pos] = (d >> 16) & 255
        self.pos += 1
        self.bytes[self.pos] = (d >> 8) & 255
        self.pos += 1
        self.bytes[self.pos] = d & 255
        self.pos += 1

    def append_string(self, d):
        for ch in d:
            self.bytes[self.pos] = ord(ch)
            self.pos += 1

    def appendByteArr(self, e, d):
        for i in range(d):
            self.bytes[self.pos] = e[i]
            self.pos += 1


def get_acknowledgement_req(a):
    buffer = ByteData(11)
    buffer.markStartOfMsg()
    buffer.appendByte(BinRespTypes["ACK_TYPE"])
    buffer.appendByte(1)
    buffer.appendByte(1)
    buffer.appendShort(4)
    buffer.appendInt(a)
    buffer.markEndOfMsg()
    return buffer.getBytes()


def prepareConnectionRequest2(jwt, sid):
    src = "JS_API"
    srcLen = len(src)
    jwtLen = len(jwt)
    redisLen = len(sid)
    buffer = ByteData(srcLen + jwtLen + redisLen + 13)
    buffer.markStartOfMsg()
    buffer.appendByte(BinRespTypes["CONNECTION_TYPE"])
    buffer.appendByte(3)
    buffer.appendByte(1)
    buffer.appendShort(jwtLen)
    buffer.append_string(jwt)
    buffer.appendByte(2)
    buffer.appendShort(redisLen)
    buffer.append_string(sid)
    buffer.appendByte(3)
    buffer.appendShort(srcLen)
    buffer.append_string(src)
    buffer.markEndOfMsg()
    return buffer.getBytes()


def getScripByteArray(scrips_str, prefix):
    if scrips_str.endswith("&"):
        scrips_str = scrips_str[:-1]
    scripArray = scrips_str.split("&")
    scripsCount = len(scripArray)
    dataLen = 0
    for i in range(scripsCount):
        scripArray[i] = prefix + "|" + scripArray[i]
        dataLen += len(scripArray[i]) + 1
    b = [0] * (dataLen + 2)
    pos = 0
    b[pos] = (scripsCount >> 8) & 255
    pos += 1
    b[pos] = scripsCount & 255
    pos += 1
    for i in range(scripsCount):
        curr = scripArray[i]
        b[pos] = len(curr) & 255
        pos += 1
        for ch in curr:
            b[pos] = ord(ch)
            pos += 1
    return b


def prepareSubsUnSubsRequest(scrips, subscribe_type, scrip_prefix, channel_num):
    dataArr = getScripByteArray(scrips, scrip_prefix)
    buffer = ByteData(len(dataArr) + 11)
    buffer.markStartOfMsg()
    buffer.appendByte(subscribe_type)
    buffer.appendByte(2)
    buffer.appendByte(1)
    buffer.appendShort(len(dataArr))
    buffer.appendByteArr(dataArr, len(dataArr))
    buffer.appendByte(2)
    buffer.appendShort(1)
    buffer.appendByte(int(channel_num))
    buffer.markEndOfMsg()
    return buffer.getBytes()


def send_json_arr_resp(a):
    return json.dumps([a])


# ─── HSWrapper (binary data parser) ─────────────────────────────────────────────

topic_list = {}


class HSWrapper:
    def __init__(self):
        self.counter = 0
        self.ack_num = 0

    def getNewTopicData(self, c):
        feed_type = c.split("|")[0]
        if feed_type == TopicTypes["SCRIP"]:
            return ScripTopicData()
        elif feed_type == TopicTypes["INDEX"]:
            return IndexTopicData()
        return None

    def getStatus(self, c, d):
        status = BinRespStat["NOT_OK"]
        field_count = buf2long(c[d:d + 1])
        d += 1
        if field_count > 0:
            d += 1  # fld
            field_length = buf2long(c[d:d + 2])
            d += 2
            status = buf2string(c[d:d + field_length])
            d += field_length
        return status

    def parseData(self, e, ws_ref=None):
        global topic_list
        pos = 0
        pos += 2  # packetsCount
        type_val = int.from_bytes(e[pos:pos + 1], 'big')
        pos += 1

        if type_val == BinRespTypes["CONNECTION_TYPE"]:
            jsonRes = {}
            fCount = int.from_bytes(e[pos:pos + 1], 'big')
            pos += 1
            if fCount >= 2:
                pos += 1  # fid
                valLen = int.from_bytes(e[pos:pos + 2], 'big')
                pos += 2
                status = e[pos:pos + valLen].decode('utf-8')
                pos += valLen
                pos += 1  # fid
                valLen = int.from_bytes(e[pos:pos + 2], 'big')
                pos += 2
                ackCount = int.from_bytes(e[pos:pos + valLen], 'big')
                if status == BinRespStat["OK"]:
                    jsonRes = {'stat': 'Ok', 'type': 'cn', 'msg': 'successful', 'stCode': 200}
                else:
                    jsonRes = {'stat': 'NotOk', 'type': 'cn', 'msg': 'failed', 'stCode': 11001}
                self.ack_num = ackCount
            elif fCount == 1:
                pos += 1
                valLen = int.from_bytes(e[pos:pos + 2], 'big')
                pos += 2
                status = e[pos:pos + valLen].decode('utf-8')
                if status == BinRespStat["OK"]:
                    jsonRes = {'stat': 'Ok', 'type': 'cn', 'msg': 'successful', 'stCode': 200}
                else:
                    jsonRes = {'stat': 'NotOk', 'type': 'cn', 'msg': 'failed', 'stCode': 11001}
            return send_json_arr_resp(jsonRes)

        elif type_val == BinRespTypes["DATA_TYPE"]:
            msg_num = 0
            if self.ack_num > 0:
                self.counter += 1
                msg_num = buf2long(e[pos:pos + 4])
                pos += 4
                if self.counter == self.ack_num:
                    req = get_acknowledgement_req(msg_num)
                    if ws_ref:
                        ws_ref.send(req, 0x2)
                    self.counter = 0
            h = []
            g = buf2long(e[pos:pos + 2])
            pos += 2
            for n in range(g):
                pos += 2  # skip
                c = buf2long(e[pos:pos + 1])
                pos += 1
                if c == ResponseTypes["SNAP"]:
                    f = buf2long(e[pos:pos + 4])
                    pos += 4
                    name_len = buf2long(e[pos:pos + 1])
                    pos += 1
                    topic_name = buf2string(e[pos:pos + name_len])
                    pos += name_len
                    d = self.getNewTopicData(topic_name)
                    if d:
                        topic_list[f] = d
                        fcount = buf2long(e[pos:pos + 1])
                        pos += 1
                        for index in range(fcount):
                            fvalue = buf2long(e[pos:pos + 4])
                            d.setLongValues(index, fvalue)
                            pos += 4
                        d.setMultiplierAndPrec()
                        fcount = buf2long(e[pos:pos + 1])
                        pos += 1
                        for index in range(fcount):
                            fid = buf2long(e[pos:pos + 1])
                            pos += 1
                            data_len = buf2long(e[pos:pos + 1])
                            pos += 1
                            str_val = buf2string(e[pos:pos + data_len])
                            pos += data_len
                            d.setStringValues(fid, str_val)
                        h.append(d.prepareData("SNAP"))
                elif c == ResponseTypes["UPDATE"]:
                    f = buf2long(e[pos:pos + 4])
                    pos += 4
                    d = topic_list.get(f)
                    if d:
                        fcount = buf2long(e[pos:pos + 1])
                        pos += 1
                        for index in range(fcount):
                            fvalue = buf2long(e[pos:pos + 4])
                            d.setLongValues(index, fvalue)
                            pos += 4
                        h.append(d.prepareData("SUB"))
            return h

        elif type_val in (BinRespTypes["SUBSCRIBE_TYPE"], BinRespTypes["UNSUBSCRIBE_TYPE"]):
            status = self.getStatus(e, pos)
            json_res = {}
            if status == BinRespStat["OK"]:
                is_sub = type_val == BinRespTypes["SUBSCRIBE_TYPE"]
                json_res = {'stat': 'Ok', 'type': 'sub' if is_sub else 'unsub',
                            'msg': 'successful', 'stCode': 200}
            else:
                json_res = {'stat': 'NotOk', 'type': 'sub', 'msg': 'failed', 'stCode': 11011}
            return send_json_arr_resp(json_res)

        elif type_val == BinRespTypes["SNAPSHOT"]:
            status = self.getStatus(e, pos)
            json_res = {'stat': 'Ok' if status == BinRespStat["OK"] else 'NotOk',
                        'type': 'snap', 'stCode': 200}
            return send_json_arr_resp(json_res)

        return None


# ─── KotakWebSocket (high-level wrapper) ────────────────────────────────────────

class KotakWebSocket:
    """
    Manages websocket connection to Kotak HSM for live market feed.
    Provides callbacks for connection, data, and error events.
    """

    def __init__(self, token, sid):
        self.token = token
        self.sid = sid
        self.ws = None
        self.hsWrapper = HSWrapper()
        self.connected = False
        self._thread = None
        # _subscriptions is PERSISTENT — every subscribe_*() call appends here.
        # On every reconnect (including run_forever auto-reconnects), all entries
        # are re-sent so ticks resume without restarting the whole WS object.
        # Bug: old code used _pending_subscribes which was cleared after first connect,
        # so auto-reconnects silently lost all subscriptions → stale feed.
        self._subscriptions = []

        # Callbacks
        self.on_connect = None
        self.on_data = None
        self.on_error = None
        self.on_close = None

    def connect(self):
        """Start websocket connection in a background thread."""
        self._thread = threading.Thread(target=self._run, daemon=True)
        self._thread.start()

    def _run(self):
        try:
            self.ws = websocket.WebSocketApp(
                WEBSOCKET_URL,
                on_open=self._on_open,
                on_message=self._on_message,
                on_error=self._on_error,
                on_close=self._on_close)
            self.ws.run_forever(ping_interval=25, ping_timeout=10, reconnect=5,
                                sslopt={"cert_reqs": ssl.CERT_NONE})
        except Exception as ex:
            if self.on_error:
                self.on_error(str(ex))

    def _on_open(self, ws):
        # Send connection request with JWT + SID
        req = prepareConnectionRequest2(self.token, self.sid)
        ws.send(req, 0x2)

    def _on_message(self, ws, data):
        if isinstance(data, bytes):
            result = self.hsWrapper.parseData(data, ws_ref=ws)
            if result:
                if isinstance(result, str):
                    parsed = json.loads(result)
                    if isinstance(parsed, list) and parsed:
                        msg = parsed[0]
                        if msg.get("type") == "cn" and msg.get("stat") == "Ok":
                            self.connected = True
                            if self.on_connect:
                                self.on_connect()
                            # Re-send ALL known subscriptions on every connect/reconnect.
                            # This covers both first connect and run_forever auto-reconnects
                            # where _pending_subscribes would already be empty.
                            for sub_req in self._subscriptions:
                                ws.send(sub_req, 0x2)
                elif isinstance(result, list):
                    for item in result:
                        if isinstance(item, dict) and self.on_data:
                            self.on_data(item)

    def _on_error(self, ws, error):
        if self.on_error:
            self.on_error(str(error))

    def _on_close(self, ws, code, msg):
        self.connected = False
        if self.on_close:
            self.on_close()

    def subscribe_scrips(self, scrips_str, channel=2):
        """
        Subscribe to scrip data feed.
        scrips_str: "nse_fo|26000&nse_fo|26009&..."
        """
        req = prepareSubsUnSubsRequest(
            scrips_str, BinRespTypes["SUBSCRIBE_TYPE"], SCRIP_PREFIX, channel)
        self._subscriptions.append(req)   # persist for reconnect
        if self.connected and self.ws:
            self.ws.send(req, 0x2)

    def subscribe_index(self, scrips_str, channel=3):
        """
        Subscribe to index feed.
        scrips_str: "nse_cm|Nifty 50"
        """
        req = prepareSubsUnSubsRequest(
            scrips_str, BinRespTypes["SUBSCRIBE_TYPE"], INDEX_PREFIX, channel)
        self._subscriptions.append(req)   # persist for reconnect
        if self.connected and self.ws:
            self.ws.send(req, 0x2)

    def close(self):
        if self.ws:
            self.ws.close()
