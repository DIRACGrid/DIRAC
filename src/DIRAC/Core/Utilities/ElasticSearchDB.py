"""
This class a wrapper around opensearchpy
It is used to query Opensearch instances.
"""

import copy
import functools
import json
import time
from datetime import datetime, timedelta
from urllib import parse as urlparse

import certifi

from DIRAC import S_ERROR, S_OK, gLogger
from DIRAC.Core.Utilities import DErrno, TimeUtilities
from DIRAC.Core.Utilities.TimeUtilities import DiracTime
from DIRAC.FrameworkSystem.Client.BundleDeliveryClient import BundleDeliveryClient

sLog = gLogger.getSubLogger(__name__)

# The opensearchpy module is imported lazily so that importing this module
# (directly or transitively, e.g. via DIRAC.Core.Base.ElasticDB from the
# JobAgent) does not require the opensearch client to be installed. It is
# only needed when an actual connection to an Elasticsearch/OpenSearch
# instance is attempted, which happens in server-side components only.
OpenSearch = None
ConflictError = None
NotFoundError = None
RequestError = None
TransportError = None
ElasticConnectionError = None
BulkIndexError = None
bulk = None
A = None
Q = None
Search = None


def _importOpenSearchpy():
    """Import and cache the opensearchpy module on first real use.

    Only the module-level names that are still unset are bound, so that
    monkeypatched values (e.g. in tests) are never overwritten.
    """
    global OpenSearch, ConflictError, NotFoundError, RequestError, TransportError
    global ElasticConnectionError, BulkIndexError, bulk, A, Q, Search

    import opensearchpy as _opensearchpy  # pylint: disable=import-error
    from opensearchpy.helpers import BulkIndexError as _BulkIndexError
    from opensearchpy.helpers import bulk as _bulk

    try:
        dslA, dslQ, dslSearch = _opensearchpy.A, _opensearchpy.Q, _opensearchpy.Search
    except AttributeError:
        from opensearch_dsl import A as dslA  # pylint: disable=import-error
        from opensearch_dsl import Q as dslQ  # pylint: disable=import-error
        from opensearch_dsl import Search as dslSearch  # pylint: disable=import-error

    if OpenSearch is None:
        OpenSearch = _opensearchpy.OpenSearch
    if ConflictError is None:
        ConflictError = _opensearchpy.ConflictError
    if NotFoundError is None:
        NotFoundError = _opensearchpy.NotFoundError
    if RequestError is None:
        RequestError = _opensearchpy.RequestError
    if TransportError is None:
        TransportError = _opensearchpy.TransportError
    if ElasticConnectionError is None:
        ElasticConnectionError = _opensearchpy.ConnectionError
    if BulkIndexError is None:
        BulkIndexError = _BulkIndexError
    if bulk is None:
        bulk = _bulk
    if A is None:
        A = dslA
    if Q is None:
        Q = dslQ
    if Search is None:
        Search = dslSearch


def ifConnected(method):
    """Decorator for checking that the connection is established."""

    @functools.wraps(method)
    def wrapper_decorator(self, *args, **kwargs):
        if self._connected:
            return method(self, *args, **kwargs)
        sLog.error("Not connected")
        return S_ERROR("Not connected")

    return wrapper_decorator


def generateDocs(data, withTimeStamp=True):
    """Generator for fast bulk indexing, yields docs

    :param list data: list of dictionaries
    :param bool withTimeStamp: add the timestamps to the docs

    :return: doc
    """
    for doc in copy.deepcopy(data):
        if withTimeStamp:
            if "timestamp" not in doc:
                sLog.warn("timestamp is not given")

            # if the timestamp is not provided, we use the current utc time.
            timestamp = doc.get("timestamp", int(TimeUtilities.toEpochMilliSeconds()))
            try:
                if isinstance(timestamp, datetime):
                    doc["timestamp"] = int(timestamp.strftime("%s"))
                elif isinstance(timestamp, str):
                    timeobj = datetime.strptime(timestamp, "%Y-%m-%d %H:%M:%S.%f")
                    doc["timestamp"] = int(timeobj.strftime("%s"))
                else:  # we assume  the timestamp is an unix epoch time (integer).
                    doc["timestamp"] = timestamp
            except (TypeError, ValueError) as e:
                # in case we are not able to convert the timestamp to epoch time....
                sLog.error("Wrong timestamp", e)
                doc["timestamp"] = int(TimeUtilities.toEpochMilliSeconds())

        sLog.debug("yielding", doc)
        yield doc


class ElasticSearchDB:
    """
    .. class:: ElasticSearchDB

    :param str url: the url to the database for example: el.cern.ch:9200
    :param str gDebugFile: is used to save the debug information to a file
    :param int timeout: the default time out to OpenSearch
    :param int RESULT_SIZE: The number of data points which will be returned by the query.
    """

    __url = ""
    __timeout = 120
    clusterName = ""
    RESULT_SIZE = 10000

    def __init__(
        self,
        host,
        port,
        user=None,
        password=None,
        indexPrefix="",
        globalIndexPrefix="",
        useSSL=True,
        useCRT=False,
        ca_certs=None,
        client_key=None,
        client_cert=None,
    ):
        """c'tor

        :param self: self reference
        :param str host: name of the database for example: MonitoringDB
        :param str port: The full name of the database for example: 'Monitoring/MonitoringDB'
        :param str user: user name to access the db
        :param str password: if the db is password protected we need to provide a password
        :param str indexPrefix: it is the indexPrefix used to get all indexes
        :param str globalIndexPrefix: global prefix prepended to all unprefixed index names and patterns;
                                      it must include any desired separator
        :param bool useSSL: We can disable using secure connection. By default we use secure connection.
        :param bool useCRT: Use certificates.
        :param str ca_certs: CA certificates bundle.
        :param str client_key: Client key.
        :param str client_cert: Client certificate.
        """
        _importOpenSearchpy()

        self._connected = False
        self.globalIndexPrefix = globalIndexPrefix
        if user and password:
            sLog.debug("Specified username and password")
            password = urlparse.quote_plus(password)
            if port:
                self.__url = f"://{user}:{password}@{host}:{port}"
            else:
                self.__url = f"://{user}:{password}@{host}"
        else:
            sLog.debug("Username and password not specified")
            if port:
                self.__url = f"://{host}:{port}"
            else:
                self.__url = f"://{host}"

        if port:
            sLog.verbose(f"Connecting to {host}:{port}, useSSL = {useSSL}")
        else:
            sLog.verbose(f"Connecting to {host}, useSSL = {useSSL}")

        if useSSL:
            self.__url = "https" + self.__url
            if ca_certs:
                casFile = ca_certs
            else:
                bd = BundleDeliveryClient()
                retVal = bd.getCAs()
                casFile = None
                if not retVal["OK"]:
                    sLog.error("CAs file does not exists:", retVal["Message"])
                    casFile = certifi.where()
                else:
                    casFile = retVal["Value"]

            self.client = OpenSearch(
                self.__url, timeout=self.__timeout, use_ssl=True, verify_certs=True, ca_certs=casFile
            )
        elif useCRT:
            self.__url = "https" + self.__url
            self.client = OpenSearch(
                self.__url,
                timeout=self.__timeout,
                use_ssl=True,
                verify_certs=True,
                ca_certs=ca_certs,
                client_cert=client_cert,
                client_key=client_key,
            )
        else:
            self.__url = "http" + self.__url
            self.client = OpenSearch(self.__url, timeout=self.__timeout)

        # Before we use the database we try to connect
        # and retrieve the cluster name

        try:
            if self.client.ping():
                # Returns True if the cluster is running, False otherwise
                result = self.client.info()
                self.clusterName = result.get("cluster_name", " ")  # pylint: disable=no-member
                sLog.debug("Database info\n", json.dumps(result, indent=4))
                self._connected = True
            else:
                sLog.error("Cannot ping OpensearchDB!")
        except ElasticConnectionError as e:
            sLog.error(repr(e))

    @property
    def globalIndexPrefix(self) -> str:
        """Global prefix prepended to all unprefixed index names and patterns."""
        return self._globalIndexPrefix

    @globalIndexPrefix.setter
    def globalIndexPrefix(self, value: str) -> None:
        self._globalIndexPrefix = (value or "").strip().lower()

    def _withGlobalPrefix(self, indexName: str) -> str:
        """Prepend the global prefix to unprefixed index names or patterns.

        The caller must pass unprefixed names. Prefix state is deliberately not inferred
        from their contents because an unprefixed index name can start with the same text
        as the configured global prefix.
        """
        if not self._globalIndexPrefix:
            return indexName

        prefixedTokens = []
        for token in indexName.split(","):
            strippedToken = token.strip()
            if not strippedToken:
                prefixedTokens.append(strippedToken)
                continue

            excluded = strippedToken.startswith("-")
            if excluded:
                strippedToken = strippedToken[1:]

            if strippedToken == "_all":
                strippedToken = "*"

            strippedToken = f"{self._globalIndexPrefix}{strippedToken}"

            if excluded:
                strippedToken = f"-{strippedToken}"
            prefixedTokens.append(strippedToken)

        return ",".join(prefixedTokens)

    @ifConnected
    def addIndexTemplate(
        self, name: str, index_patterns: list, mapping: dict, priority: int = 1, settings: dict = None
    ) -> dict:
        """Adds an index template.

        :param self: self reference
        :param str name: index name
        :param list index_patterns: unprefixed index patterns to match
        :param dict mapping: it is the mapping of the index
        """
        if settings is None:
            settings = {"index": {"number_of_shards": 1, "number_of_replicas": 1}}
        index_patterns = [self._withGlobalPrefix(pattern) for pattern in index_patterns]
        body = {
            "index_patterns": index_patterns,
            "priority": priority,
            "template": {"settings": settings, "mappings": {"properties": mapping}},
        }
        try:
            res = self.client.indices.put_index_template(name=name, body=body)
            return S_OK(res)
        except Exception as e:  # pylint: disable=broad-except
            sLog.exception()
            return S_ERROR(e)

    @ifConnected
    def query(self, index: str, query):
        """Executes a query and returns its result (uses ES DSL language).

        :param self: self reference
        :param str index: unprefixed index name
        :param dict query: It is the query in OpenSearch DSL language

        """
        index = self._withGlobalPrefix(index)
        try:
            esDSLQueryResult = self.client.search(index=index, body=query)
            return S_OK(esDSLQueryResult)
        except RequestError as re:
            return S_ERROR(re)

    @ifConnected
    def update(self, index: str, query=None, updateByQuery: bool = True, docID: str = None):
        """Executes an update of a document, and returns S_OK/S_ERROR

        :param index: unprefixed index name
        :param query: It is the query in OpenSearch DSL language
        :param updateByQuery: A bool to determine update by query or index values using index function.
        :param docID: ID for the document to be created.

        """

        sLog.debug(f"Updating {index} with {query}, updateByQuery={updateByQuery}, docID={docID}")

        if not index or not query:
            return S_ERROR("Missing index or query")

        index = self._withGlobalPrefix(index)
        try:
            if updateByQuery:
                esDSLQueryResult = self.client.update_by_query(index=index, body=query)
            else:
                esDSLQueryResult = self.client.index(index=index, body=query, id=docID)
            return S_OK(esDSLQueryResult)
        except RequestError as re:
            return S_ERROR(re)

    @ifConnected
    def getDoc(self, index: str, docID: str) -> dict:
        """Retrieves a document in an index.

        :param index: unprefixed index name
        :param docID: document ID
        """
        index = self._withGlobalPrefix(index)
        sLog.debug(f"Retrieving document {docID} in index {index}")
        try:
            return S_OK(self.client.get(index=index, id=docID)["_source"])
        except NotFoundError:
            sLog.warn("Could not find the document in index", index)
            return S_OK({})
        except RequestError as re:
            return S_ERROR(re)

    @ifConnected
    def getDocs(self, indexFunc, docIDs: list[str], vo: str) -> list[dict]:
        """Efficiently retrieve many documents from an index.

        :param indexFunc: function returning an unprefixed index name
        :param docIDs: document IDs
        """
        sLog.debug(f"Retrieving documents {docIDs}")
        docs = [{"_index": self._withGlobalPrefix(indexFunc(docID, vo)), "_id": docID} for docID in docIDs]
        try:
            response = self.client.mget(body={"docs": docs})
        except RequestError as re:
            return S_ERROR(re)
        else:
            results = {int(x["_id"]): x["_source"] if x.get("found") else {} for x in response["docs"]}
            return S_OK(results)

    @ifConnected
    def updateDoc(self, index: str, docID: str, body) -> dict:
        """Update an existing document with a script or partial document

        :param index: unprefixed index name
        :param docID: document ID
        :param body: The request definition requires either `script` or
            partial `doc`
        """
        index = self._withGlobalPrefix(index)
        sLog.debug(f"Updating document {docID} in index {index}")
        try:
            self.client.update(index=index, id=docID, body=body)
        except ConflictError:
            # updates are rather "heavy" operations from ES point of view, needing seqNo to be updated.
            # Not ideal, but we just wait and retry.
            time.sleep(1)
            self.client.update(index=index, id=docID, body=body, params={"retry_on_conflict": 3})
        except RequestError as re:
            return S_ERROR(re)
        return S_OK()

    @ifConnected
    def deleteDoc(self, index: str, docID: str):
        """Deletes a document in an index.

        :param index: unprefixed index name
        :param docID: document ID
        """
        index = self._withGlobalPrefix(index)
        sLog.debug(f"Deleting document {docID} in index {index}")
        try:
            return S_OK(self.client.delete(index=index, id=docID))
        except RequestError as re:
            return S_ERROR(re)
        except NotFoundError:
            sLog.warn("Could not find document to be deleted", f"{docID} in index {index}")
            return S_OK()

    @ifConnected
    def existsDoc(self, index: str, docID: str) -> bool:
        """Returns information about whether a document exists in an index.

        :param index: unprefixed index name
        :param docID: document ID
        """
        index = self._withGlobalPrefix(index)
        sLog.debug(f"Checking if document {docID} in index {index} exists")
        return self.client.exists(index=index, id=docID)

    @ifConnected
    def _Search(self, indexname):
        """
        Return a search object for an unprefixed index name.
        """
        _importOpenSearchpy()
        indexname = self._withGlobalPrefix(indexname)
        return Search(using=self.client, index=indexname)

    def _Q(self, name_or_query="match", **params):
        """
        It is a wrapper to ElasticDSL Query module used to create a query object.
        :param str name_or_query is the type of the query
        """
        _importOpenSearchpy()
        return Q(name_or_query, **params)

    def _A(self, name_or_agg, aggsfilter=None, **params):
        """
        It is a wrapper to ElasticDSL aggregation module, used to create an aggregation
        """
        _importOpenSearchpy()
        return A(name_or_agg, aggsfilter, **params)

    @ifConnected
    def getIndexes(self, indexName=None):
        """Return the available indexes.

        :param str indexName: optional unprefixed index-name prefix
        """
        indexPattern = f"{self._withGlobalPrefix(indexName)}*" if indexName else self._withGlobalPrefix("*")
        sLog.debug(f"Getting indices alias of {indexPattern}")
        # Only return indexes belonging to a specific prefix, for example
        # "lhcb-production" or "dirac-production".
        return list(self.client.indices.get_alias(index=indexPattern))

    @ifConnected
    def getDocTypes(self, indexName):
        """
        Returns mappings, by index.

        :param str indexName: unprefixed index name or pattern
        :return: S_OK or S_ERROR
        """
        result = []
        indexName = self._withGlobalPrefix(indexName)
        try:
            sLog.debug("Getting mappings for ", indexName)
            result = self.client.indices.get_mapping(index=indexName)
        except Exception as e:  # pylint: disable=broad-except
            sLog.exception()
            return S_ERROR(e)

        doctype = ""
        for indexConfig in result:
            if not result[indexConfig].get("mappings"):
                # there is a case when the mapping exits and the value is None...
                # this is usually an empty index or a corrupted index.
                sLog.warn(f"Index does not have mapping {indexConfig}!")
                continue
            if result[indexConfig].get("mappings"):
                doctype = result[indexConfig]["mappings"]
                break  # we suppose the mapping of all indexes are the same...

        if not doctype:
            return S_ERROR(f"{indexName} does not exists!")

        return S_OK(doctype)

    @ifConnected
    def existingIndex(self, indexName):
        """
        Checks the existance of an index, by its name

        :param str indexName: unprefixed index name
        :returns: S_OK/S_ERROR if the request is successful
        """
        indexName = self._withGlobalPrefix(indexName)
        sLog.debug(f"Checking existance of index {indexName}")
        try:
            return S_OK(self.client.indices.exists(index=indexName))
        except TransportError as e:
            sLog.exception()
            return S_ERROR(e)

    @ifConnected
    def createIndex(self, indexPrefix, mapping=None, period="day"):
        """
        :param str indexPrefix: unprefixed index name
        :param dict mapping: the configuration of the index.
        :param str period: We can specify, which kind of index will be created.
                           Currently only daily and monthly indexes are supported.

        """
        if period is not None:
            fullIndex = self.generateFullIndexName(indexPrefix, period)  # we have to create an index each period...
        else:
            sLog.warn("The period is not provided, so using non-periodic indexes names")
            fullIndex = indexPrefix
        fullIndex = self._withGlobalPrefix(fullIndex)

        try:
            if not mapping:
                self.client.indices.create(index=fullIndex)
            else:
                self.client.indices.create(index=fullIndex, body={"mappings": mapping})
            return S_OK(fullIndex)
        except Exception:  # pylint: disable=broad-except
            sLog.exception()
            return S_ERROR("Can not create the index")

    @ifConnected
    def deleteIndex(self, indexName):
        """
        :param str indexName: unprefixed index name to delete
        """
        indexName = self._withGlobalPrefix(indexName)
        sLog.info("Deleting index", indexName)
        try:
            retVal = self.client.indices.delete(index=indexName)
        except NotFoundError:
            sLog.warn("Index does not exist", indexName)
            return S_OK("Nothing to delete")
        except ValueError as e:
            return S_ERROR(DErrno.EVALUE, e)

        if retVal.get("acknowledged"):
            # if the value exists and the value is not None
            sLog.info("Deleted index", indexName)
            return S_OK(indexName)

        return S_ERROR(retVal)

    def index(self, indexName, body=None, docID=None, op_type="index"):
        """
        :param str indexName: unprefixed index name
        :param dict body: the data which will be indexed (basically the JSON)
        :param int id: optional document id
        :param str op_type: Explicit operation type. (options: 'index' (default) or 'create')
        :return: the index name in case of success.
        """

        sLog.debug(f"Indexing in {indexName} body {body}, id={docID}")

        if not indexName or not body:
            return S_ERROR("Missing index or body")

        indexName = self._withGlobalPrefix(indexName)
        try:
            res = self.client.index(index=indexName, body=body, id=docID, params={"op_type": op_type})
        except (RequestError, TransportError) as e:
            sLog.exception()
            return S_ERROR(e)

        if res.get("created") or res.get("result") in ("created", "updated"):
            # the created index exists but the value can be None.
            return S_OK(indexName)

        return S_ERROR(res)

    @ifConnected
    def bulk_index(self, indexPrefix, data=None, mapping=None, period="day", withTimeStamp=True):
        """
        :param str indexPrefix: unprefixed index name
        :param list data: contains a list of dictionary
        :param dict mapping: the mapping used by Opensearch
        :param str period: Accepts 'day' and 'month'. We can specify which kind of indexes will be created.
        :param bool withTimeStamp: add timestamp to data, if not there already.

        :returns: S_OK/S_ERROR
        """
        sLog.verbose("Bulk indexing", f"{len(data)} records will be inserted in {indexPrefix}")
        if mapping is None:
            mapping = {}

        if period is not None:
            indexName = self.generateFullIndexName(indexPrefix, period)
        else:
            indexName = indexPrefix
        sLog.debug(f"Bulk indexing into unprefixed index {indexName} with {len(data)} records")
        _importOpenSearchpy()

        # Keep existence/creation checks on unprefixed names; methods apply the global prefix internally.
        res = self.existingIndex(indexName)
        if not res["OK"]:
            return res
        if not res["Value"]:
            retVal = self.createIndex(indexPrefix, mapping, period)
            if not retVal["OK"]:
                return retVal

        # Apply the prefix at the direct OpenSearch API boundary.
        indexName = self._withGlobalPrefix(indexName)

        try:
            res = bulk(client=self.client, index=indexName, actions=generateDocs(data, withTimeStamp))
        except (BulkIndexError, RequestError) as e:
            sLog.exception()
            return S_ERROR(f"Failed to index by bulk {e!r}")

        if res[0] == len(data):
            # we have inserted all documents...
            return S_OK(len(data))
        else:
            return S_ERROR(res)

    @ifConnected
    def getUniqueValue(self, indexName, key, orderBy=False):
        """
        :param str indexName: unprefixed index name used for the query
        :param dict orderBy: it is a dictionary in case we want to order the result {key:'desc'} or {key:'asc'}
        :returns: a list of unique value for a certain key from the dictionary.
        """
        query = self._Search(indexName)

        endDate = DiracTime.utcnow()

        startDate = endDate - timedelta(days=30)

        timeFilter = self._Q(
            "range",
            timestamp={
                "lte": int(TimeUtilities.toEpochMilliSeconds(endDate)),
                "gte": int(TimeUtilities.toEpochMilliSeconds(startDate)),
            },
        )
        query = query.filter("bool", must=timeFilter)
        if orderBy:
            query.aggs.bucket(key, "terms", field=key, size=self.RESULT_SIZE, order=orderBy).metric(
                key, "cardinality", field=key
            )
        else:
            query.aggs.bucket(key, "terms", field=key, size=self.RESULT_SIZE).metric(key, "cardinality", field=key)

        try:
            query = query.extra(size=self.RESULT_SIZE)  # do not need the raw data.
            sLog.debug("Query", query.to_dict())
            result = query.execute()
        except TransportError as e:
            sLog.exception()
            return S_ERROR(e)

        values = []
        for bucket in result.aggregations[key].buckets:
            values += [bucket["key"]]
        del query
        sLog.debug("Nb of unique rows retrieved", len(values))
        return S_OK(values)

    def pingDB(self):
        """
        Try to connect to the database

        :return: S_OK(TRUE/FALSE)
        """
        connected = False
        try:
            connected = self.client.ping()
        except ElasticConnectionError as e:
            sLog.error("Cannot connect to the db", repr(e))
        return S_OK(connected)

    @ifConnected
    def deleteByQuery(self, indexName, query):
        """
        Delete data by query (careful!)

        :param str indexName: unprefixed index name
        :param str query: the JSON-formatted query for which we want to issue the delete
        """
        indexName = self._withGlobalPrefix(indexName)
        try:
            self.client.delete_by_query(index=indexName, body=query)
        except Exception as inst:
            sLog.error("ERROR: Couldn't delete data")
            return S_ERROR(inst)
        return S_OK(f"Successfully deleted data from index {indexName}")

    @staticmethod
    def generateFullIndexName(indexName, period):
        """
        Given an index prefix we create the actual index name.

        :param str indexName: it is the name of the index
        :param str period: We can specify which kind of indexes will be created (day, week, month, year, null).
        :returns: string with full index name
        """

        # if the period is not correct, we use no-period indexes (same as "null").
        if period.lower() not in ["day", "week", "month", "year", "null"]:
            sLog.error("Period is not correct: ", period)
            return indexName

        # Do NOT use datetime.today() because it is not UTC
        todayUTC = DiracTime.utcnow().date()
        suffix = None

        if period.lower() == "day":
            suffix = todayUTC.strftime("%Y-%m-%d")
        elif period.lower() == "week":
            suffix = f"{todayUTC.strftime('%Y')}-{todayUTC.isocalendar()[1]}"
        elif period.lower() == "month":
            suffix = todayUTC.strftime("%Y-%m")
        elif period.lower() == "year":
            suffix = todayUTC.strftime("%Y")
        elif period.lower() == "null":
            return indexName
        return f"{indexName}-{suffix}"
