package aws

import (
	"context"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/identitystore"
	identitystoretypes "github.com/aws/aws-sdk-go-v2/service/identitystore/types"
	"github.com/aws/aws-sdk-go-v2/service/ssoadmin"
	ssoadmintypes "github.com/aws/aws-sdk-go-v2/service/ssoadmin/types"
)

type fakeIdentityStore struct {
	usersPages       [][]identitystoretypes.User
	listUsersCalls   int
	groupMemberships map[string][]string
}

func (f *fakeIdentityStore) ListUsers(context.Context, *identitystore.ListUsersInput, ...func(*identitystore.Options)) (*identitystore.ListUsersOutput, error) {
	idx := f.listUsersCalls
	f.listUsersCalls++
	if idx >= len(f.usersPages) {
		return &identitystore.ListUsersOutput{Users: []identitystoretypes.User{}}, nil
	}
	out := &identitystore.ListUsersOutput{Users: f.usersPages[idx]}
	if idx < len(f.usersPages)-1 {
		out.NextToken = aws.String("next")
	}
	return out, nil
}

func (f *fakeIdentityStore) ListGroups(context.Context, *identitystore.ListGroupsInput, ...func(*identitystore.Options)) (*identitystore.ListGroupsOutput, error) {
	return &identitystore.ListGroupsOutput{}, nil
}

func (f *fakeIdentityStore) ListGroupMemberships(_ context.Context, in *identitystore.ListGroupMembershipsInput, _ ...func(*identitystore.Options)) (*identitystore.ListGroupMembershipsOutput, error) {
	out := &identitystore.ListGroupMembershipsOutput{}
	for _, userID := range f.groupMemberships[aws.ToString(in.GroupId)] {
		out.GroupMemberships = append(out.GroupMemberships, identitystoretypes.GroupMembership{
			GroupId:  in.GroupId,
			MemberId: &identitystoretypes.MemberIdMemberUserId{Value: userID},
		})
	}
	return out, nil
}

type fakeSSOAdmin struct {
	permissionSets           []string
	permissionSetNames       map[string]string
	accountsForPermissionSet map[string][]string
	assignments              map[string][]ssoadmintypes.AccountAssignment
}

func (f *fakeSSOAdmin) ListInstances(context.Context, *ssoadmin.ListInstancesInput, ...func(*ssoadmin.Options)) (*ssoadmin.ListInstancesOutput, error) {
	return &ssoadmin.ListInstancesOutput{}, nil
}

func (f *fakeSSOAdmin) ListPermissionSets(context.Context, *ssoadmin.ListPermissionSetsInput, ...func(*ssoadmin.Options)) (*ssoadmin.ListPermissionSetsOutput, error) {
	return &ssoadmin.ListPermissionSetsOutput{PermissionSets: f.permissionSets}, nil
}

func (f *fakeSSOAdmin) DescribePermissionSet(_ context.Context, in *ssoadmin.DescribePermissionSetInput, _ ...func(*ssoadmin.Options)) (*ssoadmin.DescribePermissionSetOutput, error) {
	name := f.permissionSetNames[aws.ToString(in.PermissionSetArn)]
	return &ssoadmin.DescribePermissionSetOutput{
		PermissionSet: &ssoadmintypes.PermissionSet{Name: aws.String(name)},
	}, nil
}

func (f *fakeSSOAdmin) ListAccountsForProvisionedPermissionSet(_ context.Context, in *ssoadmin.ListAccountsForProvisionedPermissionSetInput, _ ...func(*ssoadmin.Options)) (*ssoadmin.ListAccountsForProvisionedPermissionSetOutput, error) {
	return &ssoadmin.ListAccountsForProvisionedPermissionSetOutput{AccountIds: f.accountsForPermissionSet[aws.ToString(in.PermissionSetArn)]}, nil
}

func (f *fakeSSOAdmin) ListAccountAssignments(_ context.Context, in *ssoadmin.ListAccountAssignmentsInput, _ ...func(*ssoadmin.Options)) (*ssoadmin.ListAccountAssignmentsOutput, error) {
	key := aws.ToString(in.AccountId) + "|" + aws.ToString(in.PermissionSetArn)
	return &ssoadmin.ListAccountAssignmentsOutput{AccountAssignments: f.assignments[key]}, nil
}

func TestListUsersPagination(t *testing.T) {
	identity := &fakeIdentityStore{
		usersPages: [][]identitystoretypes.User{
			{{
				UserId:      aws.String("u1"),
				UserName:    aws.String("user1"),
				DisplayName: aws.String(""),
				Emails:      []identitystoretypes.Email{{Value: aws.String("user1@example.com")}},
			}},
			{{
				UserId:      aws.String("u2"),
				UserName:    aws.String("user2"),
				DisplayName: aws.String("User Two"),
			}},
		},
	}

	client := &Client{identityStoreID: "d-123", identitystore: identity}

	users, err := client.ListUsers(context.Background())
	if err != nil {
		t.Fatalf("ListUsers error: %v", err)
	}
	if len(users) != 2 {
		t.Fatalf("expected 2 users, got %d", len(users))
	}
	if users[0].Email != "user1@example.com" || users[0].DisplayName != "user1" {
		t.Fatalf("unexpected users[0] = %+v", users[0])
	}
	if users[1].DisplayName != "User Two" {
		t.Fatalf("expected second display name User Two, got %q", users[1].DisplayName)
	}
}

func TestListUserEntitlementsGroupExpansion(t *testing.T) {
	sso := &fakeSSOAdmin{
		permissionSets:           []string{"ps-1", "ps-2"},
		permissionSetNames:       map[string]string{"ps-1": "Admin", "ps-2": "ReadOnly"},
		accountsForPermissionSet: map[string][]string{"ps-1": {"111111111111"}, "ps-2": {"222222222222"}},
		assignments: map[string][]ssoadmintypes.AccountAssignment{
			"111111111111|ps-1": {
				{PrincipalId: aws.String("u1"), PrincipalType: ssoadmintypes.PrincipalTypeUser},
				{PrincipalId: aws.String("g1"), PrincipalType: ssoadmintypes.PrincipalTypeGroup},
			},
			"222222222222|ps-2": {
				{PrincipalId: aws.String("g1"), PrincipalType: ssoadmintypes.PrincipalTypeGroup},
			},
		},
	}

	client := &Client{
		instanceArn:     "arn:aws:sso:::instance/ssoins-123",
		identityStoreID: "d-123",
		ssoadmin:        sso,
		identitystore:   &fakeIdentityStore{groupMemberships: map[string][]string{"g1": {"u1", "u2"}}},
	}

	entitlements, err := client.ListUserEntitlements(context.Background())
	if err != nil {
		t.Fatalf("ListUserEntitlements error: %v", err)
	}

	got := make(map[string]struct{})
	for userID, facts := range entitlements {
		for _, fact := range facts {
			key := userID + "|" + fact.AccountID + "|" + fact.PermissionSetName + "|" + string(fact.AssignmentSource) + "|" + fact.GroupID
			got[key] = struct{}{}
		}
	}

	want := []string{
		"u1|111111111111|Admin|direct|",
		"u1|111111111111|Admin|group|g1",
		"u1|222222222222|ReadOnly|group|g1",
		"u2|111111111111|Admin|group|g1",
		"u2|222222222222|ReadOnly|group|g1",
	}
	for _, key := range want {
		if _, ok := got[key]; !ok {
			t.Fatalf("missing entitlement %q", key)
		}
	}
	if len(got) != len(want) {
		t.Fatalf("expected %d entitlements, got %d", len(want), len(got))
	}
}
