/*
 * FlexQL Server – v4: Async WAL + pre-allocated insert
 */

#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <cctype>
#include <cassert>
#include <cmath>
#include <cerrno>
#include <string>
#include <vector>
#include <unordered_map>
#include <algorithm>
#include <stdexcept>
#include <list>
#include <mutex>
#include <thread>
#include <atomic>
#include <condition_variable>
#include <iostream>
#include <sys/socket.h>
#include <sys/un.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <unistd.h>
#include <fcntl.h>
#include <signal.h>
#include <sys/stat.h>
#include <sys/mman.h>

/* ── configuration ─────────────────────────────────────── */
#define TCP_PORT      9000
#define UNIX_SOCK     "/tmp/flexql.sock"
#define DATA_DIR      "flexql_data"
#define WAL_FILE      "flexql_data/wal.log"
#define BACKLOG       256
#define SBUF          (8*1024*1024)
#define SLAB_SZ       (64ULL*1024*1024)

#define CELL_SLAB_BITS 21
#define CELL_SLAB      (1u << CELL_SLAB_BITS)
#define CELL_SLAB_MASK (CELL_SLAB - 1)

/* ═══════════════════════════════════════════════════════════
 * Arena
 * ═══════════════════════════════════════════════════════════ */
struct Arena {
    struct Slab { char *data; size_t used; };
    std::vector<Slab> slabs;

    Arena()  { addSlab(); }
    ~Arena() { for (auto &s : slabs) free(s.data); }
    Arena(const Arena&) = delete;
    Arena& operator=(const Arena&) = delete;
    Arena(Arena&&) = default;
    Arena& operator=(Arena&&) = default;

    void addSlab() {
        char *p = (char*)malloc(SLAB_SZ);
        if (!p) throw std::bad_alloc();
        slabs.push_back({p, 0});
    }

    inline void ensureSpace(size_t need) {
        if (slabs.back().used + need > SLAB_SZ) addSlab();
    }

    inline uint64_t append(const char *data, uint32_t len) {
        if (len == 0) return ~0ULL;
        auto &cur = slabs.back();
        if (__builtin_expect(cur.used + len > SLAB_SZ, 0)) addSlab();
        auto &s = slabs.back();
        uint64_t id = ((uint64_t)(slabs.size()-1) << 32) | (uint32_t)s.used;
        memcpy(s.data + s.used, data, len);
        s.used += len;
        return id;
    }

    inline uint64_t appendUnchecked(const char *data, uint32_t len) {
        if (len == 0) return ~0ULL;
        auto &s = slabs.back();
        uint64_t id = ((uint64_t)(slabs.size()-1) << 32) | (uint32_t)s.used;
        memcpy(s.data + s.used, data, len);
        s.used += len;
        return id;
    }

    inline const char *ptr(uint64_t id) const {
        if (__builtin_expect(id == ~0ULL, 0)) return "";
        return slabs[id >> 32].data + (uint32_t)(id & 0xFFFFFFFF);
    }

    void clear() {
        for (size_t i = 1; i < slabs.size(); i++) free(slabs[i].data);
        slabs.resize(1);
        slabs[0].used = 0;
    }
};

/* ═══════════════════════════════════════════════════════════
 * CellStore – bit-shift lookup
 * ═══════════════════════════════════════════════════════════ */
struct Cell { uint64_t id; uint32_t len; };

struct CellStore {
    struct Chunk { Cell *data; size_t used; };
    std::vector<Chunk> chunks;
    size_t total = 0;

    CellStore()  { addChunk(); }
    ~CellStore() { for (auto &c : chunks) munmap(c.data, (size_t)CELL_SLAB*sizeof(Cell)); }
    CellStore(const CellStore&) = delete;
    CellStore& operator=(const CellStore&) = delete;
    CellStore(CellStore&&) = default;
    CellStore& operator=(CellStore&&) = default;

    void addChunk() {
        size_t sz = (size_t)CELL_SLAB * sizeof(Cell);
        Cell *p = (Cell*)mmap(nullptr, sz, PROT_READ|PROT_WRITE,
                              MAP_PRIVATE|MAP_ANONYMOUS, -1, 0);
        if (p == MAP_FAILED) throw std::bad_alloc();
        chunks.push_back({p, 0});
    }

    inline void ensureSpace(size_t need) {
        if (chunks.back().used + need > CELL_SLAB) addChunk();
    }

    inline void push(uint64_t id, uint32_t len) {
        if (__builtin_expect(chunks.back().used == CELL_SLAB, 0)) addChunk();
        auto &c = chunks.back();
        c.data[c.used++] = {id, len};
        ++total;
    }

    inline void pushUnchecked(uint64_t id, uint32_t len) {
        auto &c = chunks.back();
        c.data[c.used++] = {id, len};
        ++total;
    }

    inline Cell get(size_t idx) const {
        return chunks[idx >> CELL_SLAB_BITS].data[idx & CELL_SLAB_MASK];
    }

    void clear() {
        for (size_t i = 1; i < chunks.size(); i++)
            munmap(chunks[i].data, (size_t)CELL_SLAB*sizeof(Cell));
        chunks.resize(1);
        chunks[0].used = 0;
        total = 0;
    }
};

/* ═══════════════════════════════════════════════════════════
 * WAL – Double-buffered async writes.
 * append() = memcpy to pre-allocated buffer (NEVER blocks on disk).
 * Background thread writes to disk from second buffer.
 * ═══════════════════════════════════════════════════════════ */
struct WAL {
    FILE *fp = nullptr;

    /* Double buffers for lock-free producer/consumer */
    static constexpr size_t BUF_CAP = 64*1024*1024;  /* 64MB each */
    char  *buf[2]   = {nullptr, nullptr};
    size_t used[2]  = {0, 0};
    int    active   = 0;          /* which buffer append() writes to */

    std::mutex       wmu;
    std::condition_variable wcv;
    std::thread      wthread;
    bool             stopping = false;
    bool             writePending = false;

    bool open(const char *path) {
        fp = fopen(path, "ab+");
        if (!fp) return false;
        setvbuf(fp, nullptr, _IOFBF, 4*1024*1024);
        buf[0] = (char*)malloc(BUF_CAP);
        buf[1] = (char*)malloc(BUF_CAP);
        if (!buf[0] || !buf[1]) return false;
        wthread = std::thread([this]{ writeLoop(); });
        return true;
    }

    /* Called from INSERT path (inside gMu). Just memcpy, never disk I/O. */
    void append(const char *sql, size_t len) {
        if (!fp) return;
        size_t need = 4 + len + 1;
        int a = active;
        if (used[a] + need > BUF_CAP) {
            /* Buffer full → swap and trigger bg write */
            triggerFlush();
            a = active;
        }
        uint32_t u = (uint32_t)len;
        memcpy(buf[a] + used[a], &u, 4);    used[a] += 4;
        memcpy(buf[a] + used[a], sql, len); used[a] += len;
        buf[a][used[a]++] = '\n';
    }

    void triggerFlush() {
        int old = active;
        int nw  = 1 - old;
        /* Wait for any previous write on nw to finish */
        {
            std::unique_lock<std::mutex> lk(wmu);
            wcv.wait(lk, [this]{ return !writePending; });
        }
        used[nw] = 0;       /* reset new active buffer */
        active = nw;         /* swap */
        /* Signal bg thread to write 'old' buffer */
        {
            std::lock_guard<std::mutex> lk(wmu);
            writePending = true;
        }
        wcv.notify_one();
    }

    void writeLoop() {
        while (true) {
            int writeIdx;
            size_t writeLen;
            {
                std::unique_lock<std::mutex> lk(wmu);
                wcv.wait(lk, [this]{ return writePending || stopping; });
                if (stopping && !writePending) break;
                writeIdx = 1 - active;  /* the non-active buffer */
                writeLen = used[writeIdx];
            }
            if (writeLen > 0) {
                fwrite(buf[writeIdx], 1, writeLen, fp);
                fflush(fp);
            }
            {
                std::lock_guard<std::mutex> lk(wmu);
                writePending = false;
            }
            wcv.notify_all();
            if (stopping) break;
        }
    }

    std::vector<std::string> readAll(const char *path) {
        std::vector<std::string> out;
        FILE *r = fopen(path, "rb");
        if (!r) return out;
        for (;;) {
            uint32_t len;
            if (fread(&len, 1, 4, r) != 4) break;
            std::string s(len, '\0');
            if (fread(&s[0], 1, len, r) != len) break;
            fgetc(r);
            out.push_back(std::move(s));
        }
        fclose(r);
        return out;
    }

    void flush() {
        if (!fp) return;
        /* Flush current active buffer */
        int a = active;
        if (used[a] > 0) {
            fwrite(buf[a], 1, used[a], fp);
            used[a] = 0;
        }
        fflush(fp);
    }

    void close() {
        {
            std::lock_guard<std::mutex> lk(wmu);
            stopping = true;
        }
        wcv.notify_all();
        if (wthread.joinable()) wthread.join();
        flush();
        if (fp) { fclose(fp); fp = nullptr; }
        free(buf[0]); free(buf[1]);
        buf[0] = buf[1] = nullptr;
    }
};

/* ═══════════════════════════════════════════════════════════
 * Schema + Table
 * ═══════════════════════════════════════════════════════════ */
struct ColDef { std::string name; bool pk = false; };

struct Table {
    std::string         name;
    std::vector<ColDef> cols;
    int                 nc    = 0;
    int                 pkCol = 0;
    Arena     arena;
    CellStore cells;
    bool idxDirty = false;
    std::unordered_map<std::string,std::vector<size_t>> pkIdx;

    size_t nrows() const { return cells.total / (size_t)nc; }
    inline const char* cp(size_t row, int col) const {
        Cell c = cells.get(row * nc + col);
        return arena.ptr(c.id);
    }
    inline uint32_t cl(size_t row, int col) const {
        return cells.get(row * nc + col).len;
    }
    std::string cs(size_t row, int col) const {
        return std::string(cp(row,col), cl(row,col));
    }
    int colIdx(const std::string &n) const {
        for (int i=0;i<nc;i++) if (cols[i].name==n) return i;
        return -1;
    }
    void buildIndex() {
        pkIdx.clear();
        pkIdx.reserve(nrows()*2);
        for (size_t r=0; r<nrows(); r++)
            pkIdx[cs(r,pkCol)].push_back(r);
        idxDirty = false;
    }
    void clear() {
        arena.clear(); cells.clear();
        pkIdx.clear(); idxDirty = false;
    }
};

/* ═══════════════════════════════════════════════════════════
 * LFU cache – per-table
 * ═══════════════════════════════════════════════════════════ */
struct Cache {
    static const int CAP = 8192;
    int minF = 0;
    struct E { std::string v; int f; std::list<std::string>::iterator it; };
    std::unordered_map<std::string,E>              km;
    std::unordered_map<int,std::list<std::string>> fm;

    bool get(const std::string &k, std::string &out) {
        auto i=km.find(k); if(i==km.end()) return false;
        touch(i); out=i->second.v; return true;
    }
    void put(const std::string &k, std::string v) {
        if (CAP <= 0) return;
        auto i=km.find(k);
        if (i!=km.end()){i->second.v=std::move(v);touch(i);return;}
        if ((int)km.size()>=CAP) evict();
        fm[1].push_front(k);
        km[k]={std::move(v),1,fm[1].begin()};
        minF=1;
    }
    void clear() { km.clear(); fm.clear(); minF=0; }
    bool empty() const { return km.empty(); }
private:
    using MI=std::unordered_map<std::string,E>::iterator;
    void touch(MI i){
        int f=i->second.f;
        fm[f].erase(i->second.it);
        if (fm[f].empty()){fm.erase(f);if(minF==f)++minF;}
        ++f; i->second.f=f;
        fm[f].push_front(i->first);
        i->second.it=fm[f].begin();
    }
    void evict(){
        if (fm[minF].empty()) return;
        auto it=km.find(fm[minF].back());
        if(it!=km.end()){
            fm[it->second.f].erase(it->second.it);
            if(fm[it->second.f].empty()) fm.erase(it->second.f);
            km.erase(it);
        }
    }
};

struct TableCache {
    std::unordered_map<std::string, Cache> tbl2cache;
    bool get(const std::string &tbl, const std::string &sql, std::string &out) {
        auto it = tbl2cache.find(tbl);
        if (it == tbl2cache.end()) return false;
        return it->second.get(sql, out);
    }
    void put(const std::string &tbl, const std::string &sql, std::string v) {
        tbl2cache[tbl].put(sql, std::move(v));
    }
    void inv(const std::string &tbl) {
        auto it = tbl2cache.find(tbl);
        if (it != tbl2cache.end()) it->second.clear();
    }
};

/* ═══════════════════════════════════════════════════════════
 * Global state
 * ═══════════════════════════════════════════════════════════ */
static std::unordered_map<std::string,Table> gDB;
static TableCache gCache;
static WAL        gWAL;
static std::mutex gMu;

/* ═══════════════════════════════════════════════════════════
 * Helpers
 * ═══════════════════════════════════════════════════════════ */
static std::string toUpper(std::string s){
    for(char &c:s) c=(char)toupper((unsigned char)c);
    return s;
}

static bool cmpVals(const char *a,uint32_t al,
                    const char *op,
                    const char *b,uint32_t bl)
{
    char ba[72],bb[72];
    bool num=false; double da=0,db=0;
    if (al<70 && bl<70){
        memcpy(ba,a,al); ba[al]=0;
        memcpy(bb,b,bl); bb[bl]=0;
        char *ea,*eb;
        da=strtod(ba,&ea); db=strtod(bb,&eb);
        num=(ea!=ba && eb!=bb);
    }
    switch(op[0]){
        case'=': return num?(da==db):(al==bl&&memcmp(a,b,al)==0);
        case'!': return num?(da!=db):!(al==bl&&memcmp(a,b,al)==0);
        case'<': return op[1]=='='?(num?da<=db:std::string(a,al)<=std::string(b,bl))
                                   :(num?da< db:std::string(a,al)< std::string(b,bl));
        case'>': return op[1]=='='?(num?da>=db:std::string(a,al)>=std::string(b,bl))
                                   :(num?da> db:std::string(a,al)> std::string(b,bl));
    }
    return false;
}

/* ═══════════════════════════════════════════════════════════
 * Tokeniser
 * ═══════════════════════════════════════════════════════════ */
enum class TT{ID,NUM,STR,CM,LP,RP,ST,SC,EQ,NE,LT,LE,GT,GE,DOT,END_};
struct Tok{TT t;std::string v;};

static std::vector<Tok> lex(const char *s,size_t n){
    std::vector<Tok> r; size_t i=0;
    while(i<n){
        while(i<n&&(unsigned char)s[i]<=' ')++i;
        if(i>=n) break;
        char c=s[i];
        if(c=='\''){
            ++i; std::string v;
            while(i<n&&s[i]!='\''){
                if(s[i]=='\\'&&i+1<n){++i;v+=s[i++];}
                else v+=s[i++];
            }
            if(i<n)++i;
            r.push_back({TT::STR,std::move(v)});
        } else if(c=='-'&&i+1<n&&isdigit((unsigned char)s[i+1])){
            std::string v; v+=s[i++];
            while(i<n&&(isdigit((unsigned char)s[i])||s[i]=='.'))v+=s[i++];
            r.push_back({TT::NUM,std::move(v)});
        } else if(isdigit((unsigned char)c)){
            std::string v;
            while(i<n&&(isdigit((unsigned char)s[i])||s[i]=='.'))v+=s[i++];
            r.push_back({TT::NUM,std::move(v)});
        } else if(isalpha((unsigned char)c)||c=='_'){
            std::string v;
            while(i<n&&(isalnum((unsigned char)s[i])||s[i]=='_'))v+=s[i++];
            r.push_back({TT::ID,toUpper(std::move(v))});
        } else {
            switch(c){
            case',':r.push_back({TT::CM, ","}); break;
            case'(':r.push_back({TT::LP, "("}); break;
            case')':r.push_back({TT::RP, ")"}); break;
            case'*':r.push_back({TT::ST, "*"}); break;
            case';':r.push_back({TT::SC, ";"}); break;
            case'.':r.push_back({TT::DOT,"."}); break;
            case'=':r.push_back({TT::EQ, "="}); break;
            case'!':if(i+1<n&&s[i+1]=='='){r.push_back({TT::NE,"!="});++i;}break;
            case'<':if(i+1<n&&s[i+1]=='='){r.push_back({TT::LE,"<="});++i;}
                    else r.push_back({TT::LT,"<"}); break;
            case'>':if(i+1<n&&s[i+1]=='='){r.push_back({TT::GE,">="});++i;}
                    else r.push_back({TT::GT,">"}); break;
            default: break;
            }
            ++i;
        }
    }
    r.push_back({TT::END_,""});
    return r;
}

struct Parser{
    const std::vector<Tok>&t; size_t i=0;
    const Tok&cur()const{return t[i];}
    Tok  con(){return t[i++];}
    bool is(TT x)const{return cur().t==x;}
    bool kw(const char*v)const{return cur().t==TT::ID&&cur().v==v;}
    Tok  ex(TT x){if(!is(x))throw std::runtime_error("Expected token, got '"+cur().v+"'");return con();}
    Tok  exId(){if(!is(TT::ID))throw std::runtime_error("Expected identifier, got '"+cur().v+"'");return con();}
    std::pair<std::string,std::string> colRef(){
        std::string a=exId().v;
        if(is(TT::DOT)){con();return{a,exId().v};}
        return{"",a};
    }
    const char *opStr(){
        switch(cur().t){
        case TT::EQ:return"="; case TT::NE:return"!=";
        case TT::LT:return"<"; case TT::LE:return"<=";
        case TT::GT:return">"; case TT::GE:return">=";
        default:throw std::runtime_error("Expected operator, got '"+cur().v+"'");
        }
    }
};

/* ═══════════════════════════════════════════════════════════
 * Fast INSERT scanner – pre-allocated, unchecked inner loop
 * ═══════════════════════════════════════════════════════════ */
static int countCols(const char *p,const char *end){
    while(p<end&&*p!='(')++p; if(p>=end)return 1;
    ++p; int n=1,d=0; bool s=false;
    while(p<end){
        char c=*p++;
        if(s){if(c=='\\')++p;else if(c=='\'')s=false;}
        else if(c=='\'')s=true;
        else if(c=='(')++d;
        else if(c==')'){if(!d)break;--d;}
        else if(c==','&&!d)++n;
    }
    return n;
}

static size_t parseInsertInto(const char *p,const char *end,int nc,
                               Arena &arena,CellStore &cells)
{
    size_t dataLen = (size_t)(end - p);
    if (dataLen == 0) return 0;

    /* Pre-allocate to eliminate per-cell bounds checks */
    arena.ensureSpace(dataLen);
    cells.ensureSpace(dataLen / 5 + 1);

    size_t rows=0;
    while(p<end){
        while(p<end&&*p!='(')++p; if(p>=end)break; ++p;
        for(int c=0;c<nc;c++){
            while(p<end&&((unsigned char)*p<=' '||*p==','))++p;
            if(p>=end)break;
            const char *s=p; uint32_t l;
            if(*p=='\''){
                ++p; s=p;
                while(p<end&&*p!='\''){if(*p=='\\')++p;if(p<end)++p;}
                l=(uint32_t)(p-s); if(p<end)++p;
            } else if((*p=='N'||*p=='n')&&p+4<=end&&
                      toupper(p[1])=='U'&&toupper(p[2])=='L'&&toupper(p[3])=='L'){
                s=""; l=0; p+=4;
            } else {
                while(p<end&&*p!=','&&*p!=')'&&*p!=';')++p;
                l=(uint32_t)(p-s);
                while(l>0&&(unsigned char)s[l-1]<=' ')--l;
            }
            uint64_t id=arena.appendUnchecked(s,l);
            cells.pushUnchecked(id,l);
        }
        while(p<end&&*p!=')')++p; if(p<end)++p; ++rows;
        while(p<end&&(*p==','||(unsigned char)*p<=' '))++p;
    }
    return rows;
}

/* ═══════════════════════════════════════════════════════════
 * CREATE TABLE
 * ═══════════════════════════════════════════════════════════ */
static void doCreate(Parser &p){
    bool ine=false;
    if(p.kw("IF")){p.con();if(p.kw("NOT"))p.con();if(p.kw("EXISTS"))p.con();ine=true;}
    std::string nm=p.exId().v;
    if(ine&&gDB.count(nm)){while(!p.is(TT::END_))p.con();return;}
    if(gDB.count(nm))throw std::runtime_error("Table already exists: "+nm);
    p.ex(TT::LP);
    Table tbl; tbl.name=nm; int pk=-1;
    while(!p.is(TT::RP)&&!p.is(TT::END_)){
        ColDef col; col.name=p.exId().v;
        p.exId();
        if(p.is(TT::LP)){p.con();if(p.is(TT::NUM))p.con();p.ex(TT::RP);}
        while(!p.is(TT::CM)&&!p.is(TT::RP)&&!p.is(TT::END_)){
            if(p.kw("PRIMARY")){p.con();if(p.kw("KEY"))p.con();col.pk=true;pk=(int)tbl.cols.size();}
            else if(p.kw("NOT")){p.con();if(p.kw("NULL"))p.con();}
            else if(p.kw("NULL")||p.kw("UNIQUE"))p.con();
            else if(p.kw("DEFAULT")){p.con();p.con();}
            else break;
        }
        tbl.cols.push_back(col);
        if(p.is(TT::CM))p.con();
    }
    p.ex(TT::RP);
    tbl.pkCol=(pk>=0)?pk:0;
    tbl.nc=(int)tbl.cols.size();
    gDB[nm]=std::move(tbl);
}

/* ═══════════════════════════════════════════════════════════
 * INSERT
 * ═══════════════════════════════════════════════════════════ */
static std::string doInsert(const char *sql,size_t sqlLen,bool walWrite){
    const char *p=sql,*end=sql+sqlLen;
    while(p<end&&(unsigned char)*p>' ')++p;
    while(p<end&&(unsigned char)*p<=' ')++p;
    while(p<end&&(unsigned char)*p>' ')++p;
    while(p<end&&(unsigned char)*p<=' ')++p;
    const char *ns=p;
    while(p<end&&(isalnum((unsigned char)*p)||*p=='_'))++p;
    std::string nm(ns,p); for(char &c:nm)c=(char)toupper((unsigned char)c);
    while(p<end&&(unsigned char)*p<=' ')++p;
    if(p<end&&*p=='('){
        const char *q=p+1;
        while(q<end&&(unsigned char)*q<=' ')++q;
        if(q<end&&(isalpha((unsigned char)*q)||*q=='_')){
            ++p; while(p<end&&*p!=')')++p; if(p<end)++p;
        }
    }
    while(p<end&&(unsigned char)*p<=' ')++p;
    while(p<end&&(unsigned char)*p>' '&&*p!='(')++p;

    int nc=countCols(p,end);

    std::lock_guard<std::mutex> lk(gMu);
    auto it=gDB.find(nm);
    if(it==gDB.end())throw std::runtime_error("No such table: "+nm);
    Table &tbl=it->second;
    gCache.inv(nm);
    parseInsertInto(p,end,tbl.nc,tbl.arena,tbl.cells);
    tbl.idxDirty=true;
    /* WAL: just memcpy to pre-allocated buffer, NEVER blocks on disk */
    if(walWrite) gWAL.append(sql,sqlLen);
    return "OK\nEND\n";
}

/* ═══════════════════════════════════════════════════════════
 * DELETE
 * ═══════════════════════════════════════════════════════════ */
static void doDelete(Parser &p,const std::string &sql,bool walWrite){
    p.exId();
    std::string nm=p.exId().v;
    auto it=gDB.find(nm);
    if(it==gDB.end())throw std::runtime_error("No such table: "+nm);
    Table &tbl=it->second;
    if(walWrite) gWAL.append(sql.c_str(),sql.size());
    gCache.inv(nm);

    if(!p.kw("WHERE")){tbl.clear();return;}
    p.con();
    auto [wt,wc]=p.colRef(); (void)wt;
    const char *wop=p.opStr(); p.con();
    std::string wval=p.con().v;
    int wci=tbl.colIdx(wc);
    if(wci<0)throw std::runtime_error("Unknown column: "+wc);

    Arena na; CellStore nc2;
    size_t nr=tbl.nrows();
    for(size_t r=0;r<nr;r++){
        if(cmpVals(tbl.cp(r,wci),tbl.cl(r,wci),wop,
                   wval.c_str(),(uint32_t)wval.size())) continue;
        for(int c=0;c<tbl.nc;c++)
            nc2.push(na.append(tbl.cp(r,c),tbl.cl(r,c)),tbl.cl(r,c));
    }
    tbl.arena=std::move(na);
    tbl.cells=std::move(nc2);
    tbl.pkIdx.clear(); tbl.idxDirty=false;
}

/* ═══════════════════════════════════════════════════════════
 * SELECT
 * ═══════════════════════════════════════════════════════════ */
struct WC{bool on=false;std::string tbl,col,op,val;};
struct OB{bool on=false;std::string tbl,col;bool asc=true;};

static WC parseWhere(Parser &p){
    WC w; if(!p.kw("WHERE"))return w;
    p.con(); w.on=true;
    auto [t,c]=p.colRef(); w.tbl=t; w.col=c;
    w.op=p.opStr(); p.con(); w.val=p.con().v;
    return w;
}
static OB parseOrder(Parser &p){
    OB o; if(!p.kw("ORDER"))return o;
    p.con(); if(p.kw("BY"))p.con(); o.on=true;
    auto [t,c]=p.colRef(); o.tbl=t; o.col=c;
    if(p.kw("DESC")){p.con();o.asc=false;}
    else if(p.kw("ASC"))p.con();
    return o;
}

static std::string firstTable(const std::string &sql){
    std::string up=sql;
    for(char &c:up)c=(char)toupper((unsigned char)c);
    size_t pos=up.find("FROM ");
    if(pos!=std::string::npos){
        pos+=5;
        while(pos<sql.size()&&(unsigned char)sql[pos]<=' ')++pos;
        size_t e=pos;
        while(e<sql.size()&&(isalnum((unsigned char)sql[e])||sql[e]=='_'))++e;
        return std::string(sql.c_str()+pos, e-pos);
    }
    return "";
}

static std::string doSelect(Parser &p,const std::string &sql){
    std::string tblKey=firstTable(sql);
    std::string cached;
    if(gCache.get(tblKey,sql,cached)) return cached;

    bool star=false;
    std::vector<std::pair<std::string,std::string>> sc;
    if(p.is(TT::ST)){p.con();star=true;}
    else{do{sc.push_back(p.colRef());if(p.is(TT::CM))p.con();else break;}while(true);}

    p.exId();
    std::string t1=p.exId().v;
    auto it1=gDB.find(t1);
    if(it1==gDB.end())throw std::runtime_error("No such table: "+t1);
    Table &T1=it1->second;

    bool hasJ=false; std::string jc1,jc2,t2nm; Table *T2=nullptr;
    if(p.kw("INNER")||p.kw("LEFT")||p.kw("RIGHT")||p.kw("CROSS")){
        p.con(); if(p.kw("JOIN"))p.con();
        t2nm=p.exId().v;
        auto it2=gDB.find(t2nm);
        if(it2==gDB.end())throw std::runtime_error("No such table: "+t2nm);
        T2=&it2->second; hasJ=true;
        if(p.kw("ON")){
            p.con();
            auto [a,ac]=p.colRef(); p.ex(TT::EQ);
            auto [b,bc]=p.colRef();
            jc1=ac; jc2=bc;
        }
    }

    WC w=parseWhere(p);
    OB o=parseOrder(p);
    std::string res; res.reserve(64*1024);

    if(!hasJ){
        int wci=-1;
        if(w.on){wci=T1.colIdx(w.col);if(wci<0)throw std::runtime_error("Unknown column: "+w.col);}
        std::vector<int> oc;
        if(star){for(int i=0;i<T1.nc;i++)oc.push_back(i);}
        else{
            for(auto &[qt,qc]:sc){
                (void)qt;
                int ci=T1.colIdx(qc);
                if(ci<0)throw std::runtime_error("Unknown column: "+qc);
                oc.push_back(ci);
            }
        }
        std::vector<size_t> matched;
        bool usePK = w.on && w.op=="=" && wci==T1.pkCol && !o.on;
        if(usePK){
            if(T1.idxDirty)T1.buildIndex();
            auto hit=T1.pkIdx.find(w.val);
            if(hit!=T1.pkIdx.end())
                for(size_t r:hit->second) matched.push_back(r);
        } else {
            matched.reserve(T1.nrows());
            for(size_t r=0;r<T1.nrows();r++){
                if(!w.on||cmpVals(T1.cp(r,wci),T1.cl(r,wci),
                                   w.op.c_str(),
                                   w.val.c_str(),(uint32_t)w.val.size()))
                    matched.push_back(r);
            }
        }
        if(o.on){
            int oci=T1.colIdx(o.col);
            if(oci<0)throw std::runtime_error("Unknown ORDER BY column: "+o.col);
            bool asc=o.asc;
            std::stable_sort(matched.begin(),matched.end(),[&](size_t a,size_t b){
                const char *av=T1.cp(a,oci); uint32_t al=T1.cl(a,oci);
                const char *bv=T1.cp(b,oci); uint32_t bl=T1.cl(b,oci);
                char ba[72],bb[72]; bool num=false; double da=0,db=0;
                if(al<70&&bl<70){
                    memcpy(ba,av,al);ba[al]=0;
                    memcpy(bb,bv,bl);bb[bl]=0;
                    char *ea,*eb; da=strtod(ba,&ea); db=strtod(bb,&eb);
                    num=(ea!=ba&&eb!=bb);
                }
                bool less=num?(da<db):(al==bl?memcmp(av,bv,al)<0:
                                       std::string(av,al)<std::string(bv,bl));
                return asc?less:!less;
            });
        }
        for(size_t ri:matched){
            res+="ROW ";
            for(size_t i=0;i<oc.size();i++){
                if(i)res+=' ';
                res.append(T1.cp(ri,oc[i]),T1.cl(ri,oc[i]));
            }
            res+='\n';
        }
    }
    else {
        int j1=T1.colIdx(jc1),j2=T2->colIdx(jc2);
        if(j1<0)throw std::runtime_error("Unknown join column: "+jc1);
        if(j2<0)throw std::runtime_error("Unknown join column: "+jc2);
        int wci1=-1,wci2=-1; bool wonT1=true;
        if(w.on){
            if(!w.tbl.empty()){
                wonT1=(w.tbl==t1);
                int ci=wonT1?T1.colIdx(w.col):T2->colIdx(w.col);
                if(ci<0)throw std::runtime_error("Unknown column: "+w.col);
                if(wonT1)wci1=ci; else wci2=ci;
            } else {
                wci1=T1.colIdx(w.col); wci2=T2->colIdx(w.col);
                if(wci1>=0)wonT1=true;
                else if(wci2>=0)wonT1=false;
                else throw std::runtime_error("Unknown column: "+w.col);
            }
        }
        std::vector<std::pair<int,int>> oc;
        if(star){
            for(int i=0;i<T1.nc;i++)oc.push_back({0,i});
            for(int i=0;i<T2->nc;i++)oc.push_back({1,i});
        } else {
            for(auto &[qt,qc]:sc){
                if(!qt.empty()){
                    bool o1=(qt==t1);
                    int ci=o1?T1.colIdx(qc):T2->colIdx(qc);
                    if(ci<0)throw std::runtime_error("Unknown column: "+qc);
                    oc.push_back({o1?0:1,ci});
                } else {
                    int c1=T1.colIdx(qc),c2=T2->colIdx(qc);
                    if(c1>=0)oc.push_back({0,c1});
                    else if(c2>=0)oc.push_back({1,c2});
                    else throw std::runtime_error("Unknown column: "+qc);
                }
            }
        }
        std::unordered_map<std::string,std::vector<size_t>> h2;
        h2.reserve(T2->nrows()*2);
        for(size_t r=0;r<T2->nrows();r++)
            h2[T2->cs(r,j2)].push_back(r);
        std::vector<std::pair<size_t,size_t>> joined;
        joined.reserve(512);
        const char *wop=w.on?w.op.c_str():nullptr;
        uint32_t wvl=w.on?(uint32_t)w.val.size():0;
        for(size_t r1=0;r1<T1.nrows();r1++){
            auto hit=h2.find(T1.cs(r1,j1));
            if(hit==h2.end())continue;
            for(size_t r2:hit->second){
                if(w.on){
                    int wci=wonT1?wci1:wci2;
                    const char *wv=wonT1?T1.cp(r1,wci):T2->cp(r2,wci);
                    uint32_t wl=wonT1?T1.cl(r1,wci):T2->cl(r2,wci);
                    if(!cmpVals(wv,wl,wop,w.val.c_str(),wvl))continue;
                }
                joined.push_back({r1,r2});
            }
        }
        if(o.on){
            int o1=T1.colIdx(o.col),o2=T2->colIdx(o.col);
            bool asc=o.asc;
            std::stable_sort(joined.begin(),joined.end(),[&](auto &a,auto &b){
                const char *av,*bv; uint32_t al,bl2;
                if(o1>=0){av=T1.cp(a.first,o1);al=T1.cl(a.first,o1);
                           bv=T1.cp(b.first,o1);bl2=T1.cl(b.first,o1);}
                else{av=T2->cp(a.second,o2);al=T2->cl(a.second,o2);
                     bv=T2->cp(b.second,o2);bl2=T2->cl(b.second,o2);}
                bool less=(al==bl2?memcmp(av,bv,al)<0:
                           std::string(av,al)<std::string(bv,bl2));
                return asc?less:!less;
            });
        }
        for(auto &[r1,r2]:joined){
            res+="ROW ";
            for(size_t i=0;i<oc.size();i++){
                if(i)res+=' ';
                if(oc[i].first==0)res.append(T1.cp(r1,oc[i].second),T1.cl(r1,oc[i].second));
                else              res.append(T2->cp(r2,oc[i].second),T2->cl(r2,oc[i].second));
            }
            res+='\n';
        }
    }
    gCache.put(tblKey,sql,res);
    return res;
}

/* ═══════════════════════════════════════════════════════════
 * Main SQL executor
 * ═══════════════════════════════════════════════════════════ */
static std::string execSQL(const char *raw,size_t rawLen,bool walWrite=true){
    while(rawLen>0&&((unsigned char)raw[rawLen-1]<=' '||raw[rawLen-1]==';'))--rawLen;
    size_t skip=0;
    while(skip<rawLen&&(unsigned char)raw[skip]<=' ')++skip;
    raw+=skip; rawLen-=skip;
    if(rawLen==0)return"OK\nEND\n";

    if(rawLen>=6){
        unsigned char c0=toupper((unsigned char)raw[0]);
        unsigned char c1=toupper((unsigned char)raw[1]);
        if(c0=='I'&&c1=='N'){
            try{ return doInsert(raw,rawLen,walWrite); }
            catch(const std::exception &e){
                return std::string("ERROR:")+e.what()+"\nEND\n";
            }
        }
    }

    try{
        auto toks=lex(raw,rawLen);
        Parser p{toks};
        std::string kw=p.exId().v;
        std::string rows;
        std::lock_guard<std::mutex> lk(gMu);
        if(kw=="CREATE"){
            std::string sub=p.exId().v;
            if(sub=="TABLE") doCreate(p);
            else throw std::runtime_error("Unknown CREATE: "+sub);
            if(walWrite) gWAL.append(raw,rawLen);
        }
        else if(kw=="DELETE"){
            doDelete(p,std::string(raw,rawLen),walWrite);
        }
        else if(kw=="SELECT"){
            rows=doSelect(p,std::string(raw,rawLen));
        }
        else if(kw=="DROP"){
            if(p.kw("TABLE"))p.con();
            std::string nm=p.exId().v;
            gDB.erase(nm); gCache.inv(nm);
            if(walWrite) gWAL.append(raw,rawLen);
        }
        else{
            throw std::runtime_error("Unknown command: "+kw);
        }
        return rows+"OK\nEND\n";
    }
    catch(const std::exception &e){
        return std::string("ERROR:")+e.what()+"\nEND\n";
    }
}

/* ═══════════════════════════════════════════════════════════
 * WAL replay
 * ═══════════════════════════════════════════════════════════ */
static void replayWAL(){
    auto recs=gWAL.readAll(WAL_FILE);
    if(recs.empty())return;
    std::cout<<"[WAL] replaying "<<recs.size()<<" records..."<<std::endl;
    for(auto &sql:recs){
        try{ execSQL(sql.c_str(),sql.size(),false); }
        catch(...){}
    }
    std::cout<<"[WAL] done"<<std::endl;
}

/* ═══════════════════════════════════════════════════════════
 * Network
 * ═══════════════════════════════════════════════════════════ */
static void tuneSock(int fd,bool isTCP){
    if(isTCP){int y=1;setsockopt(fd,IPPROTO_TCP,TCP_NODELAY,&y,sizeof y);}
    int sz=SBUF;
    setsockopt(fd,SOL_SOCKET,SO_RCVBUF,&sz,sizeof sz);
    setsockopt(fd,SOL_SOCKET,SO_SNDBUF,&sz,sizeof sz);
}

static void handleClient(int cfd,bool isTCP){
    tuneSock(cfd,isTCP);
    /* 1MB buffer: fits full INSERT batch in one recv, uses memchr not string::find */
    static constexpr size_t RECV_BUF = 1024*1024;
    char *buf = (char*)malloc(RECV_BUF);
    if (!buf) { close(cfd); return; }
    size_t pendLen = 0;

    while(true){
        if (pendLen >= RECV_BUF) break;
        ssize_t r=recv(cfd, buf+pendLen, RECV_BUF-pendLen, 0);
        if(r<=0)break;
        pendLen += (size_t)r;

        size_t pos=0;
        bool sendFailed=false;
        while(pos < pendLen){
            const char *semi=(const char*)memchr(buf+pos, ';', pendLen-pos);
            if(!semi)break;
            size_t stmtLen = (size_t)(semi - (buf+pos)) + 1;
            std::string resp=execSQL(buf+pos, stmtLen);
            pos += stmtLen;
            size_t sent=0;
            while(sent<resp.size()){
                ssize_t w=send(cfd,resp.c_str()+sent,resp.size()-sent,MSG_NOSIGNAL);
                if(w<=0){sendFailed=true;break;}
                sent+=(size_t)w;
            }
            if(sendFailed)break;
        }
        if(sendFailed)break;
        pendLen -= pos;
        if(pendLen > 0) memmove(buf, buf+pos, pendLen);
    }
    free(buf);
    close(cfd);
}

static void acceptLoop(int lfd,bool isTCP){
    while(true){
        struct sockaddr_storage ca{}; socklen_t cl=sizeof ca;
        int cfd=accept(lfd,(sockaddr*)&ca,&cl);
        if(cfd<0)continue;
        std::thread([cfd,isTCP]{handleClient(cfd,isTCP);}).detach();
    }
}

/* ═══════════════════════════════════════════════════════════
 * main
 * ═══════════════════════════════════════════════════════════ */
int main(){
    signal(SIGPIPE,SIG_IGN);
    mkdir(DATA_DIR,0755);

    if(!gWAL.open(WAL_FILE)){
        std::cerr<<"Cannot open WAL file: "<<WAL_FILE<<"\n";
        return 1;
    }
    replayWAL();

    int tcpFd=socket(AF_INET,SOCK_STREAM,0);
    {int o=1;setsockopt(tcpFd,SOL_SOCKET,SO_REUSEADDR,&o,sizeof o);}
    tuneSock(tcpFd,true);
    struct sockaddr_in addr{};
    addr.sin_family=AF_INET; addr.sin_addr.s_addr=INADDR_ANY;
    addr.sin_port=htons(TCP_PORT);
    if(bind(tcpFd,(sockaddr*)&addr,sizeof addr)<0){perror("bind");return 1;}
    listen(tcpFd,BACKLOG);

    unlink(UNIX_SOCK);
    int unixFd=socket(AF_UNIX,SOCK_STREAM,0);
    {
        struct sockaddr_un ua{};
        ua.sun_family=AF_UNIX;
        strncpy(ua.sun_path,UNIX_SOCK,sizeof ua.sun_path-1);
        if(bind(unixFd,(sockaddr*)&ua,sizeof ua)<0){
            perror("unix bind"); unixFd=-1;
        } else {
            listen(unixFd,BACKLOG);
            tuneSock(unixFd,false);
        }
    }

    std::cout<<"FlexQL server on TCP:"<<TCP_PORT<<"\n";
    if(unixFd>=0) std::cout<<"FlexQL fast path: "<<UNIX_SOCK<<"\n";

    if(unixFd>=0)
        std::thread([unixFd]{acceptLoop(unixFd,false);}).detach();

    acceptLoop(tcpFd,true);
    gWAL.close();
    return 0;
}
