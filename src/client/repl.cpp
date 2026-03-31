#include "flexql.h"
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <string>
#include <iostream>

static int printRow(void*,int argc,char**argv,char**cols){
    for(int i=0;i<argc;i++) printf("%s = %s\n",cols[i],argv[i]?argv[i]:"NULL");
    printf("\n"); return 0;
}
int main(int argc,char**argv){
    const char *host="127.0.0.1"; int port=9000;
    if(argc>=3){host=argv[1];port=atoi(argv[2]);}
    FlexQL *db=nullptr;
    if(flexql_open(host,port,&db)!=FLEXQL_OK){fprintf(stderr,"Cannot connect\n");return 1;}
    printf("Connected to FlexQL\n");
    std::string line,stmt;
    while(true){
        printf("flexql> ");fflush(stdout);
        if(!std::getline(std::cin,line))break;
        if(line==".exit"||line==".quit"){puts("bye");break;}
        stmt+=line+" ";
        if(stmt.find(';')!=std::string::npos){
            char *err=nullptr;
            if(flexql_exec(db,stmt.c_str(),printRow,nullptr,&err)!=FLEXQL_OK)
                fprintf(stderr,"Error: %s\n",err?err:"?");
            if(err)flexql_free(err);
            stmt.clear();
        }
    }
    flexql_close(db);
}
