#pragma once

#include <vector>
#include <iostream>
#include <string>
#include <chrono>
#include <memory>

#include <grpcpp/grpcpp.h>
#include <grpcpp/health_check_service_interface.h>
#include <grpcpp/ext/proto_server_reflection_plugin.h>
#include "rubble_kv_store.grpc.pb.h"

using grpc::Channel;
using grpc::ClientContext;
using grpc::Status;
using grpc::ClientReaderWriter;

using rubble::RubbleKvStoreService;
using rubble::Op;
using rubble::OpReply;

// client class used by the non-tail node in the chain to forward the op to the downstream node.
class Forwarder{
  public:
    Forwarder(std::shared_ptr<Channel> channel)
        : stub_(RubbleKvStoreService::NewStub(channel)) {
      OpenStream();
    };

    ~Forwarder(){
      std::cout << "forwarder destroyed\n";
    }

    // forward the op to the next node
    void Forward(const Op& op){
      if (need_recovery || stream_ == nullptr) {
        OpenStream();
      }
      if (WriteOp(op)) {
        return;
      }

      CloseStream("Forward write failed");
      OpenStream();
      if (!WriteOp(op)) {
        CloseStream("Forward retry failed");
        need_recovery = true;
      }
    }

    void ReadReply(OpReply *reply) {
      if (!stream_->Read(reply)) {
        CloseStream("Forward read failed");
        assert(false);
      }
    }

    // forward the op to the next node
    void WritesDone() {
        CloseStream("forwarder writes done");
    }

    void set_idx(int s, int c) {
      shard_idx = s;
      client_idx = c;
    }
  
  private:
    void OpenStream() {
      context_.reset(new ClientContext());
      stream_ = stub_->DoOp(context_.get());
      need_recovery = false;
    }

    bool WriteOp(const Op& op) {
      return stream_ != nullptr && stream_->Write(op);
    }

    void CloseStream(const char* reason) {
      if (stream_ == nullptr) {
        return;
      }
      stream_->WritesDone();
      Status s = stream_->Finish();
      std::cout << reason
                << " msg: " << s.error_message()
                << " detail: " << s.error_details()
                << " debug: " << (context_ == nullptr ? "" : context_->debug_error_string())
                << " shard: " << shard_idx << " client: " << client_idx << std::endl;
      stream_.reset();
      context_.reset();
    }

    // Out of the passed in Channel comes the stub, stored here, our view of the
    // server's exposed services.
    int shard_idx = -1;
    int client_idx = -1;
    std::unique_ptr<ClientContext> context_;
    std::unique_ptr<RubbleKvStoreService::Stub> stub_;
    std::unique_ptr<ClientReaderWriter<Op, OpReply> > stream_;
    bool need_recovery = false;
};
