// Regenerate with root -l -b -q tests/fixtures/linked_mc/make_fixture.C
#include <TClonesArray.h>
#include <TFile.h>
#include <TLorentzVector.h>
#include <TTree.h>

namespace {
void write_tree(const char *name, bool accepted, bool unique, bool ambiguous = false) {
    TTree tree(name, name);
    UInt_t run = 31057, count = 2, combos = 0, beams = 1;
    constexpr ULong64_t first_event = (1ULL << 53) + 1;
    ULong64_t event = first_event;
    Int_t pids[] = {310, 310}, beam_indices[] = {0, 0};
    TClonesArray product_values("TLorentzVector");
    auto *products = &product_values;
    tree.Branch("RunNumber", &run, "RunNumber/i");
    tree.Branch("EventNumber", &event, "EventNumber/l");
    tree.Branch("NumThrown", &count, "NumThrown/i");
    tree.Branch("Thrown__PID", pids, "Thrown__PID[NumThrown]/I");
    tree.Branch("Thrown__P4", &products, 32000, 0);
    if (accepted) {
        tree.Branch("NumCombos", &combos, "NumCombos/i");
        tree.Branch("NumBeam", &beams, "NumBeam/i");
        tree.Branch("ComboBeam__BeamIndex", beam_indices, "ComboBeam__BeamIndex[NumCombos]/I");
    }
    for (int entry = 0; entry < (accepted ? 2 : 3); ++entry) {
        const int truth_event = accepted ? 1 - entry : (ambiguous && entry == 0 ? 1 : entry);
        const double base = 2.0 + 2.0 * truth_event;
        const double delta = accepted ? 2e-6 : 0.0;
        if (unique) event = first_event + truth_event;
        else if (entry == 2) ++event;
        combos = entry == 0 ? 2 : 1;
        products->Clear();
        new ((*products)[0]) TLorentzVector(0.1, 0, 0.5, base + (accepted ? 1 : 0) + delta);
        new ((*products)[1]) TLorentzVector(0.1, 0, 0.5, base + (accepted ? 0 : 1) + delta);
        tree.Fill();
    }
    tree.Write();
}
}

void make_fixture() {
    TFile file("tests/fixtures/linked_mc/linked.root", "RECREATE");
    write_tree("Accepted_Tree", true, false);
    write_tree("Thrown_Tree", false, false);
    write_tree("Unique_Accepted_Tree", true, true);
    write_tree("Unique_Thrown_Tree", false, true);
    write_tree("Ambiguous_Thrown_Tree", false, false, true);
}
