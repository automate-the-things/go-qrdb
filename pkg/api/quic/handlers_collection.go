// Copyright (c) 2026 Jeremy Hahn
// Copyright (c) 2026 Automate The Things, LLC
//
// This file is part of go-qrdb.
//
// go-qrdb is dual-licensed:
//
// 1. GNU Affero General Public License v3.0 (AGPL-3.0)
//    See LICENSE file or visit https://www.gnu.org/licenses/agpl-3.0.html
//
// 2. Commercial License
//    Contact licensing@automatethethings.com for commercial licensing options.

package quic

import (
	"context"
	"encoding/json"

	"google.golang.org/protobuf/proto"

	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
	"github.com/jeremyhahn/go-qrdb/pkg/api/internal/collectionpb"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// handleCollectionCreate creates a new document collection.
func (s *Server) handleCollectionCreate(ctx context.Context, payload []byte) ([]byte, error) {
	var req pb.CreateCollectionRequest
	if err := proto.Unmarshal(payload, &req); err != nil {
		return nil, &UnmarshalError{Err: err}
	}
	collectionSvc, svcErr := s.collectionSvcFor(ctx, req.GetDatabase())
	if svcErr != nil {
		return nil, svcErr
	}
	info, err := collectionSvc.CreateCollection(ctx, collectionpb.CreateRequestFromProto(&req))
	if err != nil {
		return nil, err
	}
	resp, err := proto.Marshal(collectionpb.InfoToProto(info))
	if err != nil {
		return nil, &MarshalError{Err: err}
	}
	return resp, nil
}

// handleCollectionGetInfo returns metadata about a specific collection.
func (s *Server) handleCollectionGetInfo(ctx context.Context, payload []byte) ([]byte, error) {
	var req pb.GetCollectionInfoRequest
	if err := proto.Unmarshal(payload, &req); err != nil {
		return nil, &UnmarshalError{Err: err}
	}
	collectionSvc, svcErr := s.collectionSvcFor(ctx, req.GetDatabase())
	if svcErr != nil {
		return nil, svcErr
	}
	info, err := collectionSvc.GetCollectionInfo(ctx, req.GetDatabase(), req.GetName())
	if err != nil {
		return nil, err
	}
	resp, err := proto.Marshal(collectionpb.InfoToProto(info))
	if err != nil {
		return nil, &MarshalError{Err: err}
	}
	return resp, nil
}

// handleCollectionList returns all collections within a database.
func (s *Server) handleCollectionList(ctx context.Context, payload []byte) ([]byte, error) {
	var req pb.ListCollectionsRequest
	if err := proto.Unmarshal(payload, &req); err != nil {
		return nil, &UnmarshalError{Err: err}
	}
	collectionSvc, svcErr := s.collectionSvcFor(ctx, req.GetDatabase())
	if svcErr != nil {
		return nil, svcErr
	}
	svcResp, err := collectionSvc.ListCollections(ctx, &service.ListCollectionsRequest{
		Database: req.GetDatabase(),
	})
	if err != nil {
		return nil, err
	}
	pbCollections := make([]*pb.CollectionInfoResponse, len(svcResp.Collections))
	for i, c := range svcResp.Collections {
		ci := c
		pbCollections[i] = collectionpb.InfoToProto(&ci)
	}
	resp, err := proto.Marshal(&pb.ListCollectionsResponse{Collections: pbCollections})
	if err != nil {
		return nil, &MarshalError{Err: err}
	}
	return resp, nil
}

// handleCollectionDrop removes a collection and all its documents.
func (s *Server) handleCollectionDrop(ctx context.Context, payload []byte) ([]byte, error) {
	var req pb.DropCollectionRequest
	if err := proto.Unmarshal(payload, &req); err != nil {
		return nil, &UnmarshalError{Err: err}
	}
	collectionSvc, svcErr := s.collectionSvcFor(ctx, req.GetDatabase())
	if svcErr != nil {
		return nil, svcErr
	}
	if err := collectionSvc.DropCollection(ctx, &service.DropCollectionRequest{
		Database: req.GetDatabase(),
		Name:     req.GetName(),
	}); err != nil {
		return nil, err
	}
	return nil, nil
}

// handleCollectionInsertDocument inserts a document into a collection.
func (s *Server) handleCollectionInsertDocument(ctx context.Context, payload []byte) ([]byte, error) {
	var req pb.InsertDocumentRequest
	if err := proto.Unmarshal(payload, &req); err != nil {
		return nil, &UnmarshalError{Err: err}
	}
	collectionSvc, svcErr := s.collectionSvcFor(ctx, req.GetDatabase())
	if svcErr != nil {
		return nil, svcErr
	}
	var doc map[string]interface{}
	if err := json.Unmarshal([]byte(req.GetDocument()), &doc); err != nil {
		return nil, &InvalidArgumentError{Reason: "invalid document JSON: " + err.Error()}
	}
	svcResp, err := collectionSvc.InsertDocument(ctx, &service.InsertDocumentRequest{
		Database:   req.GetDatabase(),
		Collection: req.GetCollection(),
		Document:   doc,
	})
	if err != nil {
		return nil, err
	}
	resp, err := proto.Marshal(&pb.InsertDocumentResponse{Id: svcResp.ID})
	if err != nil {
		return nil, &MarshalError{Err: err}
	}
	return resp, nil
}

// handleCollectionGetDocument retrieves a single document by ID.
func (s *Server) handleCollectionGetDocument(ctx context.Context, payload []byte) ([]byte, error) {
	var req pb.GetDocumentRequest
	if err := proto.Unmarshal(payload, &req); err != nil {
		return nil, &UnmarshalError{Err: err}
	}
	collectionSvc, svcErr := s.collectionSvcFor(ctx, req.GetDatabase())
	if svcErr != nil {
		return nil, svcErr
	}
	svcResp, err := collectionSvc.GetDocument(ctx, &service.GetDocumentRequest{
		Database:   req.GetDatabase(),
		Collection: req.GetCollection(),
		ID:         req.GetId(),
	})
	if err != nil {
		return nil, err
	}
	docJSON, err := json.Marshal(svcResp.Document)
	if err != nil {
		return nil, &MarshalError{Err: err}
	}
	resp, err := proto.Marshal(&pb.DocumentResponse{
		Id:       svcResp.ID,
		Document: string(docJSON),
	})
	if err != nil {
		return nil, &MarshalError{Err: err}
	}
	return resp, nil
}

// handleCollectionUpdateDocument replaces an existing document.
func (s *Server) handleCollectionUpdateDocument(ctx context.Context, payload []byte) ([]byte, error) {
	var req pb.UpdateDocumentRequest
	if err := proto.Unmarshal(payload, &req); err != nil {
		return nil, &UnmarshalError{Err: err}
	}
	collectionSvc, svcErr := s.collectionSvcFor(ctx, req.GetDatabase())
	if svcErr != nil {
		return nil, svcErr
	}
	var doc map[string]interface{}
	if err := json.Unmarshal([]byte(req.GetDocument()), &doc); err != nil {
		return nil, &InvalidArgumentError{Reason: "invalid document JSON: " + err.Error()}
	}
	if _, err := collectionSvc.UpdateDocument(ctx, &service.UpdateDocumentRequest{
		Database:   req.GetDatabase(),
		Collection: req.GetCollection(),
		ID:         req.GetId(),
		Document:   doc,
	}); err != nil {
		return nil, err
	}
	return nil, nil
}

// handleCollectionDeleteDocument removes a document by ID.
func (s *Server) handleCollectionDeleteDocument(ctx context.Context, payload []byte) ([]byte, error) {
	var req pb.DeleteDocumentRequest
	if err := proto.Unmarshal(payload, &req); err != nil {
		return nil, &UnmarshalError{Err: err}
	}
	collectionSvc, svcErr := s.collectionSvcFor(ctx, req.GetDatabase())
	if svcErr != nil {
		return nil, svcErr
	}
	if _, err := collectionSvc.DeleteDocument(ctx, &service.DeleteDocumentRequest{
		Database:   req.GetDatabase(),
		Collection: req.GetCollection(),
		ID:         req.GetId(),
	}); err != nil {
		return nil, err
	}
	return nil, nil
}

// handleCollectionListDocuments returns a paginated list of documents.
func (s *Server) handleCollectionListDocuments(ctx context.Context, payload []byte) ([]byte, error) {
	var req pb.ListDocumentsRequest
	if err := proto.Unmarshal(payload, &req); err != nil {
		return nil, &UnmarshalError{Err: err}
	}
	collectionSvc, svcErr := s.collectionSvcFor(ctx, req.GetDatabase())
	if svcErr != nil {
		return nil, svcErr
	}
	svcResp, err := collectionSvc.ListDocuments(ctx, &service.ListDocumentsRequest{
		Database:   req.GetDatabase(),
		Collection: req.GetCollection(),
		PageSize:   req.GetPageSize(),
		PageToken:  req.GetPageToken(),
	})
	if err != nil {
		return nil, err
	}
	pbDocs := make([]*pb.DocumentResponse, len(svcResp.Documents))
	for i, d := range svcResp.Documents {
		docJSON, marshalErr := json.Marshal(d.Document)
		if marshalErr != nil {
			return nil, &MarshalError{Err: marshalErr}
		}
		pbDocs[i] = &pb.DocumentResponse{
			Id:       d.ID,
			Document: string(docJSON),
		}
	}
	resp, err := proto.Marshal(&pb.ListDocumentsResponse{
		Documents:     pbDocs,
		NextPageToken: svcResp.NextPageToken,
		TotalCount:    svcResp.TotalCount,
	})
	if err != nil {
		return nil, &MarshalError{Err: err}
	}
	return resp, nil
}

// ---------------------------------------------------------------------------
// Collection type conversion helpers
// ---------------------------------------------------------------------------
