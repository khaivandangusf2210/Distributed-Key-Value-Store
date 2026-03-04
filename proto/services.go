package pb

import (
	"context"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type KVServiceServer interface {
	Get(context.Context, *GetRequest) (*GetResponse, error)
	Put(context.Context, *PutRequest) (*PutResponse, error)
	Delete(context.Context, *DeleteRequest) (*DeleteResponse, error)
	BatchPut(context.Context, *BatchPutRequest) (*BatchPutResponse, error)
	Scan(context.Context, *ScanRequest) (*ScanResponse, error)
}

type KVServiceClient interface {
	Get(context.Context, *GetRequest, ...grpc.CallOption) (*GetResponse, error)
	Put(context.Context, *PutRequest, ...grpc.CallOption) (*PutResponse, error)
	Delete(context.Context, *DeleteRequest, ...grpc.CallOption) (*DeleteResponse, error)
	BatchPut(context.Context, *BatchPutRequest, ...grpc.CallOption) (*BatchPutResponse, error)
	Scan(context.Context, *ScanRequest, ...grpc.CallOption) (*ScanResponse, error)
}

type kvServiceClient struct {
	cc grpc.ClientConnInterface
}

func NewKVServiceClient(cc grpc.ClientConnInterface) KVServiceClient {
	return &kvServiceClient{cc: cc}
}

func (c *kvServiceClient) Get(ctx context.Context, req *GetRequest, opts ...grpc.CallOption) (*GetResponse, error) {
	out := new(GetResponse)
	err := c.cc.Invoke(ctx, "/distributedkv.proto.KVService/Get", req, out, opts...)
	return out, err
}

func (c *kvServiceClient) Put(ctx context.Context, req *PutRequest, opts ...grpc.CallOption) (*PutResponse, error) {
	out := new(PutResponse)
	err := c.cc.Invoke(ctx, "/distributedkv.proto.KVService/Put", req, out, opts...)
	return out, err
}

func (c *kvServiceClient) Delete(ctx context.Context, req *DeleteRequest, opts ...grpc.CallOption) (*DeleteResponse, error) {
	out := new(DeleteResponse)
	err := c.cc.Invoke(ctx, "/distributedkv.proto.KVService/Delete", req, out, opts...)
	return out, err
}

func (c *kvServiceClient) BatchPut(ctx context.Context, req *BatchPutRequest, opts ...grpc.CallOption) (*BatchPutResponse, error) {
	out := new(BatchPutResponse)
	err := c.cc.Invoke(ctx, "/distributedkv.proto.KVService/BatchPut", req, out, opts...)
	return out, err
}

func (c *kvServiceClient) Scan(ctx context.Context, req *ScanRequest, opts ...grpc.CallOption) (*ScanResponse, error) {
	out := new(ScanResponse)
	err := c.cc.Invoke(ctx, "/distributedkv.proto.KVService/Scan", req, out, opts...)
	return out, err
}

func RegisterKVServiceServer(s grpc.ServiceRegistrar, srv KVServiceServer) {
	s.RegisterService(&grpc.ServiceDesc{
		ServiceName: "distributedkv.proto.KVService",
		HandlerType: (*KVServiceServer)(nil),
		Methods: []grpc.MethodDesc{
			{MethodName: "Get", Handler: wrapUnary("/distributedkv.proto.KVService/Get", func(ctx context.Context, req *GetRequest) (any, error) { return srv.Get(ctx, req) })},
			{MethodName: "Put", Handler: wrapUnary("/distributedkv.proto.KVService/Put", func(ctx context.Context, req *PutRequest) (any, error) { return srv.Put(ctx, req) })},
			{MethodName: "Delete", Handler: wrapUnary("/distributedkv.proto.KVService/Delete", func(ctx context.Context, req *DeleteRequest) (any, error) { return srv.Delete(ctx, req) })},
			{MethodName: "BatchPut", Handler: wrapUnary("/distributedkv.proto.KVService/BatchPut", func(ctx context.Context, req *BatchPutRequest) (any, error) { return srv.BatchPut(ctx, req) })},
			{MethodName: "Scan", Handler: wrapUnary("/distributedkv.proto.KVService/Scan", func(ctx context.Context, req *ScanRequest) (any, error) { return srv.Scan(ctx, req) })},
		},
	}, srv)
}

type RaftServiceServer interface {
	RequestVote(context.Context, *RequestVoteRequest) (*RequestVoteResponse, error)
	AppendEntries(context.Context, *AppendEntriesRequest) (*AppendEntriesResponse, error)
	InstallSnapshot(RaftService_InstallSnapshotServer) error
}

type RaftServiceClient interface {
	RequestVote(context.Context, *RequestVoteRequest, ...grpc.CallOption) (*RequestVoteResponse, error)
	AppendEntries(context.Context, *AppendEntriesRequest, ...grpc.CallOption) (*AppendEntriesResponse, error)
	InstallSnapshot(context.Context, ...grpc.CallOption) (RaftService_InstallSnapshotClient, error)
}

type raftServiceClient struct {
	cc grpc.ClientConnInterface
}

func NewRaftServiceClient(cc grpc.ClientConnInterface) RaftServiceClient {
	return &raftServiceClient{cc: cc}
}

func (c *raftServiceClient) RequestVote(ctx context.Context, req *RequestVoteRequest, opts ...grpc.CallOption) (*RequestVoteResponse, error) {
	out := new(RequestVoteResponse)
	err := c.cc.Invoke(ctx, "/distributedkv.proto.RaftService/RequestVote", req, out, opts...)
	return out, err
}

func (c *raftServiceClient) AppendEntries(ctx context.Context, req *AppendEntriesRequest, opts ...grpc.CallOption) (*AppendEntriesResponse, error) {
	out := new(AppendEntriesResponse)
	err := c.cc.Invoke(ctx, "/distributedkv.proto.RaftService/AppendEntries", req, out, opts...)
	return out, err
}

func (c *raftServiceClient) InstallSnapshot(ctx context.Context, opts ...grpc.CallOption) (RaftService_InstallSnapshotClient, error) {
	stream, err := c.cc.NewStream(ctx, &grpc.StreamDesc{ClientStreams: true}, "/distributedkv.proto.RaftService/InstallSnapshot", opts...)
	if err != nil {
		return nil, err
	}
	return &raftServiceInstallSnapshotClient{ClientStream: stream}, nil
}

type RaftService_InstallSnapshotClient interface {
	Send(*InstallSnapshotChunk) error
	CloseAndRecv() (*InstallSnapshotResponse, error)
	grpc.ClientStream
}

type raftServiceInstallSnapshotClient struct {
	grpc.ClientStream
}

func (c *raftServiceInstallSnapshotClient) Send(chunk *InstallSnapshotChunk) error {
	return c.ClientStream.SendMsg(chunk)
}

func (c *raftServiceInstallSnapshotClient) CloseAndRecv() (*InstallSnapshotResponse, error) {
	if err := c.ClientStream.CloseSend(); err != nil {
		return nil, err
	}
	out := new(InstallSnapshotResponse)
	if err := c.ClientStream.RecvMsg(out); err != nil {
		return nil, err
	}
	return out, nil
}

type RaftService_InstallSnapshotServer interface {
	SendAndClose(*InstallSnapshotResponse) error
	Recv() (*InstallSnapshotChunk, error)
	grpc.ServerStream
}

func RegisterRaftServiceServer(s grpc.ServiceRegistrar, srv RaftServiceServer) {
	s.RegisterService(&grpc.ServiceDesc{
		ServiceName: "distributedkv.proto.RaftService",
		HandlerType: (*RaftServiceServer)(nil),
		Methods: []grpc.MethodDesc{
			{MethodName: "RequestVote", Handler: wrapUnary("/distributedkv.proto.RaftService/RequestVote", func(ctx context.Context, req *RequestVoteRequest) (any, error) { return srv.RequestVote(ctx, req) })},
			{MethodName: "AppendEntries", Handler: wrapUnary("/distributedkv.proto.RaftService/AppendEntries", func(ctx context.Context, req *AppendEntriesRequest) (any, error) { return srv.AppendEntries(ctx, req) })},
		},
		Streams: []grpc.StreamDesc{
			{
				StreamName:    "InstallSnapshot",
				ClientStreams: true,
				Handler: func(service any, stream grpc.ServerStream) error {
					return srv.InstallSnapshot(&raftServiceInstallSnapshotServer{ServerStream: stream})
				},
			},
		},
	}, srv)
}

type raftServiceInstallSnapshotServer struct {
	grpc.ServerStream
}

func (s *raftServiceInstallSnapshotServer) SendAndClose(resp *InstallSnapshotResponse) error {
	return s.ServerStream.SendMsg(resp)
}

func (s *raftServiceInstallSnapshotServer) Recv() (*InstallSnapshotChunk, error) {
	in := new(InstallSnapshotChunk)
	if err := s.ServerStream.RecvMsg(in); err != nil {
		return nil, err
	}
	return in, nil
}

type AdminServiceServer interface {
	GetClusterInfo(context.Context, *GetClusterInfoRequest) (*GetClusterInfoResponse, error)
	GetShardMap(context.Context, *GetShardMapRequest) (*GetShardMapResponse, error)
	GetNodeStatus(context.Context, *GetNodeStatusRequest) (*GetNodeStatusResponse, error)
}

type AdminServiceClient interface {
	GetClusterInfo(context.Context, *GetClusterInfoRequest, ...grpc.CallOption) (*GetClusterInfoResponse, error)
	GetShardMap(context.Context, *GetShardMapRequest, ...grpc.CallOption) (*GetShardMapResponse, error)
	GetNodeStatus(context.Context, *GetNodeStatusRequest, ...grpc.CallOption) (*GetNodeStatusResponse, error)
}

type adminServiceClient struct {
	cc grpc.ClientConnInterface
}

func NewAdminServiceClient(cc grpc.ClientConnInterface) AdminServiceClient {
	return &adminServiceClient{cc: cc}
}

func (c *adminServiceClient) GetClusterInfo(ctx context.Context, req *GetClusterInfoRequest, opts ...grpc.CallOption) (*GetClusterInfoResponse, error) {
	out := new(GetClusterInfoResponse)
	err := c.cc.Invoke(ctx, "/distributedkv.proto.AdminService/GetClusterInfo", req, out, opts...)
	return out, err
}

func (c *adminServiceClient) GetShardMap(ctx context.Context, req *GetShardMapRequest, opts ...grpc.CallOption) (*GetShardMapResponse, error) {
	out := new(GetShardMapResponse)
	err := c.cc.Invoke(ctx, "/distributedkv.proto.AdminService/GetShardMap", req, out, opts...)
	return out, err
}

func (c *adminServiceClient) GetNodeStatus(ctx context.Context, req *GetNodeStatusRequest, opts ...grpc.CallOption) (*GetNodeStatusResponse, error) {
	out := new(GetNodeStatusResponse)
	err := c.cc.Invoke(ctx, "/distributedkv.proto.AdminService/GetNodeStatus", req, out, opts...)
	return out, err
}

func RegisterAdminServiceServer(s grpc.ServiceRegistrar, srv AdminServiceServer) {
	s.RegisterService(&grpc.ServiceDesc{
		ServiceName: "distributedkv.proto.AdminService",
		HandlerType: (*AdminServiceServer)(nil),
		Methods: []grpc.MethodDesc{
			{MethodName: "GetClusterInfo", Handler: wrapUnary("/distributedkv.proto.AdminService/GetClusterInfo", func(ctx context.Context, req *GetClusterInfoRequest) (any, error) { return srv.GetClusterInfo(ctx, req) })},
			{MethodName: "GetShardMap", Handler: wrapUnary("/distributedkv.proto.AdminService/GetShardMap", func(ctx context.Context, req *GetShardMapRequest) (any, error) { return srv.GetShardMap(ctx, req) })},
			{MethodName: "GetNodeStatus", Handler: wrapUnary("/distributedkv.proto.AdminService/GetNodeStatus", func(ctx context.Context, req *GetNodeStatusRequest) (any, error) { return srv.GetNodeStatus(ctx, req) })},
		},
	}, srv)
}

func wrapUnary[T any](method string, fn func(context.Context, *T) (any, error)) grpc.MethodHandler {
	return func(srv any, ctx context.Context, dec func(any) error, interceptor grpc.UnaryServerInterceptor) (any, error) {
		in := new(T)
		if err := dec(in); err != nil {
			return nil, err
		}
		if interceptor == nil {
			return fn(ctx, in)
		}
		info := &grpc.UnaryServerInfo{
			Server:     srv,
			FullMethod: method,
		}
		handler := func(ctx context.Context, req any) (any, error) {
			typed, ok := req.(*T)
			if !ok {
				return nil, status.Error(codes.Internal, "unexpected request type")
			}
			return fn(ctx, typed)
		}
		return interceptor(ctx, in, info, handler)
	}
}
