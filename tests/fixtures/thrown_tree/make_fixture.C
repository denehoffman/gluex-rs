// Regenerate with root -l -b -q tests/fixtures/thrown_tree/make_fixture.C
// The checked-in file lets the reader tests run without ROOT.
#include <TClonesArray.h>
#include <TFile.h>
#include <TLorentzVector.h>
#include <TTree.h>

void make_fixture() {
    TFile file("tests/fixtures/thrown_tree/thrown.root", "RECREATE");
    TTree tree("Thrown_Tree", "Thrown Tree fixture");
    UInt_t run = 31057, count = 7;
    ULong64_t event = (1ULL << 53) + 1;
    Float_t weight = 2.5;
    Int_t pids[] = {211, -211, 211, -211, 2212, 310, 310};
    Int_t parents[] = {5, 5, 6, 6, -1, -1, -1};
    TLorentzVector beam_value(0, 0, 8.5, 8.5);
    auto *beam = &beam_value;
    TClonesArray particle_values("TLorentzVector");
    auto *particles = &particle_values;
    tree.Branch("RunNumber", &run, "RunNumber/i");
    tree.Branch("EventNumber", &event, "EventNumber/l");
    tree.Branch("NumThrown", &count, "NumThrown/i");
    tree.Branch("MCWeight", &weight, "MCWeight/F");
    tree.Branch("Thrown__PID", pids, "Thrown__PID[NumThrown]/I");
    tree.Branch("Thrown__ParentIndex", parents, "Thrown__ParentIndex[NumThrown]/I");
    tree.Branch("Thrown__P4", &particles, 32000, 0);
    tree.Branch("ThrownBeam__P4", "TLorentzVector", &beam, 32000, 0);

    for (int entry = 0; entry < 2; ++entry) {
        particles->Clear();
        for (UInt_t i = 0; i < count; ++i) {
            new ((*particles)[i]) TLorentzVector(0, 0, 1 + i, 2 + i + 10 * entry);
        }
        tree.Fill();
        ++event;
        weight = -0.5;
        beam->SetPxPyPzE(0, 0, 8.7, 8.7);
        parents[0] = 6;
        parents[1] = 6;
        parents[2] = 5;
        parents[3] = 5;
    }
    tree.Write();
}
