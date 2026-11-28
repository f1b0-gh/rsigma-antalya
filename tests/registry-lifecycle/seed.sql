-- Two explicitly provisioned fixture identities. Only the reviewer has human approval authority.
INSERT INTO lookout.team(id,name) VALUES ('00000000-0000-0000-0000-000000000020','Registry fixture');
INSERT INTO lookout.actor(id,issuer,subject,display_name) VALUES
('00000000-0000-0000-0000-000000000001','https://fixture.invalid','qualifier','Fixture qualifier'),
('00000000-0000-0000-0000-000000000002','https://fixture.invalid','reviewer','Fixture human reviewer');
INSERT INTO lookout.membership(team_id,actor_id) SELECT '00000000-0000-0000-0000-000000000020',id FROM lookout.actor;
INSERT INTO lookout.registry_tenant(tenant,team_id) VALUES ('alice','00000000-0000-0000-0000-000000000020');
INSERT INTO lookout.registry_manager(tenant,team_id,actor_id) SELECT 'alice',team_id,actor_id FROM lookout.membership;
INSERT INTO lookout.registry_human_approver(tenant,actor_id) VALUES ('alice','00000000-0000-0000-0000-000000000002');
INSERT INTO lookout.registry_scope(tenant,environment,pipeline) VALUES ('alice','fixture','zeek');
